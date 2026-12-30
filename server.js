// Muse Mobile Control fast relay. Zero dependencies, in-memory only.
const http = require('http');
const crypto = require('crypto');

const SECRET = process.env.RELAY_SECRET || '';
const PORT = process.env.PORT || 3000;
const CMD_TTL = 5 * 60 * 1000;
const RES_TTL = 10 * 60 * 1000;
const MAX_BODY = 5 * 1024 * 1024;
const LONG_POLL_MS = 25000;

let queue = [];            // {id, cmd, ts}
let phoneWaiters = new Set();
let results = new Map();   // id -> {data, ts}
let resWaiters = new Map();// id -> Set of waiter fns
let doneIds = new Set();   // ids phone reported executed (bounded)

function authed(req) {
  const given = req.headers['x-relay-secret'] || '';
  if (!SECRET || given.length !== SECRET.length) return false;
  return crypto.timingSafeEqual(Buffer.from(given), Buffer.from(SECRET));
}
function sendJson(res, code, obj) {
  if (res.writableEnded) return;
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}
function readBody(req, res, cb) {
  let size = 0; const chunks = [];
  req.on('data', c => {
    size += c.length;
    if (size > MAX_BODY) { sendJson(res, 413, { error: 'body too large (max 5MB)' }); req.destroy(); }
    else chunks.push(c);
  });
  req.on('end', () => {
    if (res.writableEnded) return;
    try { cb(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); }
    catch (e) { sendJson(res, 400, { error: 'bad json' }); }
  });
  req.on('error', () => {});
}
function prune() {
  const now = Date.now();
  queue = queue.filter(c => now - c.ts < CMD_TTL);
  for (const [id, r] of results) if (now - r.ts > RES_TTL) results.delete(id);
  if (doneIds.size > 500) doneIds = new Set([...doneIds].slice(-250));
}
setInterval(prune, 60000).unref();

function nextCommand(lastDoneId) {
  prune();
  if (lastDoneId) doneIds.add(lastDoneId);
  queue = queue.filter(c => !doneIds.has(c.id));
  return queue.length ? queue[0] : null;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (req.method === 'GET' && url.pathname === '/health') return sendJson(res, 200, { ok: true });
  if (!authed(req)) return sendJson(res, 401, { error: 'unauthorized' });

  if (req.method === 'POST' && url.pathname === '/cmd') {
    return readBody(req, res, body => {
      if (!body.id || typeof body.cmd !== 'string') return sendJson(res, 400, { error: 'id and cmd required' });
      prune();
      queue = queue.filter(c => c.id !== body.id);
      queue.push({ id: String(body.id), cmd: body.cmd, ts: Date.now() });
      if (queue.length > 5) queue = queue.slice(-5);
      for (const wake of [...phoneWaiters]) wake();
      sendJson(res, 200, { ok: true });
    });
  }

  if (req.method === 'GET' && url.pathname === '/poll') {
    const lastDoneId = url.searchParams.get('done') || '';
    const cmd = nextCommand(lastDoneId);
    if (cmd) { queue = queue.filter(c => c.id !== cmd.id); doneIds.add(cmd.id); return sendJson(res, 200, cmd); }
    let finished = false;
    const wake = () => {
      if (finished) return;
      const c = nextCommand(lastDoneId);
      if (!c) return;
      finished = true; phoneWaiters.delete(wake); clearTimeout(timer);
      queue = queue.filter(x => x.id !== c.id); doneIds.add(c.id);
      sendJson(res, 200, c);
    };
    const timer = setTimeout(() => {
      if (finished) return;
      finished = true; phoneWaiters.delete(wake);
      sendJson(res, 200, {});
    }, LONG_POLL_MS);
    phoneWaiters.add(wake);
    req.on('close', () => { finished = true; phoneWaiters.delete(wake); clearTimeout(timer); });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/res') {
    return readBody(req, res, body => {
      if (!body.id) return sendJson(res, 400, { error: 'id required' });
      const id = String(body.id);
      results.set(id, { data: body, ts: Date.now() });
      const waiters = resWaiters.get(id);
      if (waiters) for (const wake of [...waiters]) wake();
      sendJson(res, 200, { ok: true });
    });
  }

  if (req.method === 'GET' && url.pathname === '/res') {
    const id = url.searchParams.get('id') || '';
    const deliver = () => {
      const r = results.get(id);
      if (!r) return false;
      results.delete(id);
      sendJson(res, 200, r.data);
      return true;
    };
    if (deliver()) return;
    let finished = false;
    if (!resWaiters.has(id)) resWaiters.set(id, new Set());
    const wake = () => {
      if (finished) return;
      if (deliver()) { finished = true; cleanup(); }
    };
    const cleanup = () => {
      clearTimeout(timer);
      const s = resWaiters.get(id);
      if (s) { s.delete(wake); if (!s.size) resWaiters.delete(id); }
    };
    const timer = setTimeout(() => {
      if (finished) return;
      finished = true; cleanup();
      sendJson(res, 200, {});
    }, LONG_POLL_MS);
    resWaiters.get(id).add(wake);
    req.on('close', () => { finished = true; cleanup(); });
    return;
  }

  sendJson(res, 404, { error: 'not found' });
});
server.listen(PORT, () => console.log('muse-relay listening on ' + PORT));
