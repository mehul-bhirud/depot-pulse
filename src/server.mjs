import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { timingSafeEqual } from 'node:crypto';
import { pathToFileURL } from 'node:url';
import { createStore, HttpError } from './store.mjs';

const staticFiles = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
  ['/styles.css', ['styles.css', 'text/css; charset=utf-8']],
  ...['yard', 'staffing', 'staffing-model'].map(name =>
    [`/${name}.js`, [`${name}.js`, 'text/javascript; charset=utf-8']]),
  ...['yard', 'staffing'].map(name =>
    [`/${name}.css`, [`${name}.css`, 'text/css; charset=utf-8']]),
]);

function sameToken(actual, expected) {
  const a = Buffer.from(actual);
  const b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}

function json(response, status, payload) {
  response.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  response.end(JSON.stringify(payload));
}

async function readJson(request) {
  if (request.headers['content-type']?.split(';')[0].trim().toLowerCase() !== 'application/json') {
    throw new HttpError(415, 'Send application/json');
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > 128 * 1024) {
      request.resume();
      throw new HttpError(413, 'Event too large');
    }
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new HttpError(400, 'Invalid JSON');
  }
}

export function createApp({ databasePath = ':memory:', sinkToken = '', appToken = '', now = Date.now } = {}) {
  const store = createStore(databasePath, now);
  const server = createServer(async (request, response) => {
    response.setHeader('Cache-Control', 'no-store');
    response.setHeader('X-Content-Type-Options', 'nosniff');
    response.setHeader('Content-Security-Policy', "default-src 'self'; frame-ancestors 'none'; base-uri 'none'");
    try {
      const url = new URL(request.url, 'http://localhost');
      const path = url.pathname;
      if (path === '/health' && request.method === 'GET') return json(response, 200, { ok: true });
      if (path === '/favicon.ico' && request.method === 'GET') {
        response.writeHead(204);
        response.end();
        return;
      }
      if (path === '/api/events' && request.method === 'POST') {
        if (sinkToken && !sameToken(request.headers.authorization ?? '', `Bearer ${sinkToken}`)) {
          return json(response, 401, { error: 'Invalid sink credentials' });
        }
        const applied = store.ingest(await readJson(request));
        return json(response, 200, { applied });
      }
      if (appToken && path !== '/health') {
        const authorization = request.headers.authorization ?? '';
        const basic = authorization.startsWith('Basic ') ? Buffer.from(authorization.slice(6), 'base64').toString() : '';
        const delimiter = basic.indexOf(':');
        if (delimiter < 0 || !sameToken(basic.slice(delimiter + 1), appToken)) {
          response.setHeader('WWW-Authenticate', 'Basic realm="Cooling inspection"');
          return json(response, 401, { error: 'Sign in to the operator board' });
        }
      }
      if (path === '/api/board' && request.method === 'GET') {
        return json(response, 200, store.board(url.searchParams.get('run') ?? undefined));
      }
      if (path === '/api/actions' && request.method === 'POST') {
        return json(response, 200, { action: store.act(await readJson(request)) });
      }
      if (request.method === 'GET' && staticFiles.has(path)) {
        const [file, contentType] = staticFiles.get(path);
        const body = readFileSync(new URL(`../public/${file}`, import.meta.url));
        response.writeHead(200, { 'Content-Type': contentType });
        response.end(body);
        return;
      }
      return json(response, 404, { error: 'Not found' });
    } catch (error) {
      if (!(error instanceof HttpError)) console.error(error);
      if (!response.headersSent) json(response, error.status ?? 500, { error: error.status ? error.message : 'Application error' });
    }
  });
  server.store = store;
  server.once('close', () => store.close());
  return server;
}

export function startServer() {
  const { SINK_TOKEN = '', APP_TOKEN = '', WEB_HOST = '127.0.0.1', PORT = '3000',
    DATABASE_PATH = 'data/board.sqlite' } = process.env;
  if (!['127.0.0.1', 'localhost', '::1'].includes(WEB_HOST) && (!SINK_TOKEN || !APP_TOKEN || SINK_TOKEN === APP_TOKEN)) {
    throw new Error('Public binding requires distinct SINK_TOKEN and APP_TOKEN values');
  }
  const app = createApp({ databasePath: DATABASE_PATH, sinkToken: SINK_TOKEN, appToken: APP_TOKEN });
  app.listen(Number(PORT), WEB_HOST, () => console.log(`Operator board listening on ${WEB_HOST}:${PORT}`));
  return app;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) startServer();
