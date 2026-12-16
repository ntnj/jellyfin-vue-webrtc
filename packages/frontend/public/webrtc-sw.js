/* global clients, fetch, Response, ReadableStream, MessageChannel, URL, setTimeout, clearTimeout */

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);
const FETCH_TIMEOUT_MS = 60_000;
const PULL_SIZE = 8;
// An empty origin means explicitly inactive. Missing entries need a cold-start query.
const origins = new Map();

function stripTrailingSlashes(path) {
  let end = path.length;

  while (end > 0 && path.codePointAt(end - 1) === 47) {
    end -= 1;
  }

  return path.slice(0, end);
}

function isBypassPath(pathname) {
  const lower = stripTrailingSlashes(pathname.toLowerCase());

  return lower.endsWith('/webrtc/info')
    || lower.endsWith('/webrtc/offer');
}

globalThis.addEventListener('install', () => {
  void globalThis.skipWaiting();
});

globalThis.addEventListener('activate', (event) => {
  event.waitUntil(clients.claim());
});

globalThis.addEventListener('message', (event) => {
  const { data, source } = event;

  if (source?.type === 'window' && data?.type === 'WEBRTC_SET_ORIGIN' && typeof data.origin === 'string') {
    origins.set(source.id, data.origin);
    event.ports[0]?.postMessage({ type: 'WEBRTC_ORIGIN_ACK', origin: data.origin });
  }
});

/*
 * A worker restart does not fire controllerchange. Ask only the requesting window,
 * without disclosing the URL, headers or body until we know the route matches.
 */
async function restoreOrigin(client, signal) {
  const { port1, port2 } = new MessageChannel();
  const { promise, resolve, reject } = Promise.withResolvers();
  const timeout = setTimeout(() => reject(new Error('WebRTC origin query timed out')), 5000);
  const abort = () => reject(signal.reason);

  signal.addEventListener('abort', abort, { once: true });
  port1.addEventListener('message', ({ data }) => {
    if (data?.type === 'WEBRTC_ORIGIN_ACK' && typeof data.origin === 'string') {
      resolve(data.origin);
    }
  });
  port1.start();

  try {
    client.postMessage({ type: 'WEBRTC_GET_ORIGIN' }, [port2]);

    const origin = await promise;

    // A newer SET_ORIGIN may have arrived during the query.
    if (!origins.has(client.id)) {
      origins.set(client.id, origin);
    }
  } finally {
    clearTimeout(timeout);
    signal.removeEventListener('abort', abort);
    port1.close();
  }
}

async function routeFetch(request, clientId, url) {
  const cold = !origins.has(clientId);
  const client = clientId && await clients.get(clientId);

  if (!client || client.type !== 'window') {
    throw new Error('WebRTC requesting window unavailable');
  }

  const { signal, method } = request;

  signal.throwIfAborted();

  if (cold && !origins.has(clientId)) {
    await restoreOrigin(client, signal);
  }

  if (cold && origins.get(clientId) !== url.origin) {
    return await fetch(request);
  }

  // Once routed, never replay the request over HTTP, even if the tunnel disappears.
  const body = method === 'GET' || method === 'HEAD' ? undefined : await request.arrayBuffer();

  signal.throwIfAborted();

  const { port1: port, port2 } = new MessageChannel();
  const { promise, resolve, reject } = Promise.withResolvers();
  let controller;
  let credits = 0;
  let timeout;

  function cleanup() {
    clearTimeout(timeout);
    signal.removeEventListener('abort', abort);
    port.close();
  }

  function cancel() {
    port.postMessage({ type: 'ABORT' });
    cleanup();
  }

  function fail(error) {
    cancel();
    controller?.error(error);
    reject(error);
  }

  function abort() {
    fail(signal.reason);
  }

  function armTimeout() {
    clearTimeout(timeout);
    timeout = setTimeout(() => fail(new Error('WebRTC fetch timed out')), FETCH_TIMEOUT_MS);
  }

  port.addEventListener('message', ({ data }) => {
    clearTimeout(timeout);

    try {
      if (data.type === 'HEADERS' && !controller) {
        if (method === 'HEAD' || NULL_BODY_STATUSES.has(data.status)) {
          resolve(new Response(undefined, data));
          cancel();

          return;
        }

        const stream = new ReadableStream({
          start(value) {
            controller = value;
          },
          pull() {
            // Only time out outstanding demand, never a paused media consumer.
            armTimeout();

            if (!credits) {
              credits = PULL_SIZE;
              port.postMessage({ type: 'PULL', count: credits });
            }
          },
          cancel
        });

        resolve(new Response(stream, data));
      } else if (data.type === 'CHUNK' && controller && credits > 0) {
        credits--;
        controller.enqueue(new Uint8Array(data.chunk));
      } else if (data.type === 'END' && controller) {
        controller.close();
        cleanup();
      } else {
        fail(new Error(data.error || 'WebRTC fetch failed'));
      }
    } catch (error) {
      fail(error);
    }
  });
  port.addEventListener('messageerror', () => fail(new Error('Invalid WebRTC response')));
  port.start();
  signal.addEventListener('abort', abort, { once: true });
  armTimeout();

  try {
    client.postMessage(
      {
        type: 'WEBRTC_FETCH',
        request: {
          origin: url.origin,
          method,
          path: `${url.pathname}${url.search}`,
          headers: [...request.headers],
          body
        }
      },
      body ? [port2, body] : [port2]
    );
  } catch (error) {
    cleanup();
    throw error;
  }

  return await promise;
}

globalThis.addEventListener('fetch', (event) => {
  const { request, clientId } = event;
  const url = new URL(request.url);

  if (url.origin === globalThis.location.origin || isBypassPath(url.pathname)
    || (origins.has(clientId) && origins.get(clientId) !== url.origin)) {
    return;
  }

  event.respondWith(routeFetch(request, clientId, url));
});
