/* global navigator, URL, Response, Request, MessageChannel, ReadableStream, AbortController, setTimeout, clearTimeout */
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { setImmediate } from 'node:timers/promises';
import { runInNewContext } from 'node:vm';
import { transformWithOxc } from 'vite';
import { test } from 'vitest';

const origin = 'https://media.example';
const worker = await readFile(new URL('../public/webrtc-sw.js', import.meta.url), 'utf8');
const bridge = await readFile(new URL('../src/plugins/remote/webrtc/sw-bridge.ts', import.meta.url), 'utf8');
const { code } = await transformWithOxc(bridge, 'sw-bridge.ts', {
  define: {
    'import.meta.env.BASE_URL': JSON.stringify('./'),
    'import.meta.url': JSON.stringify('https://app.example/sub/assets/main.js')
  }
});
const { WebRtcServiceWorkerBridge } = await import(`data:text/javascript,${encodeURIComponent(code)}`);

// Wire a controlled tab to the real worker script via native MessagePorts.
async function setup(handler, schedule = setTimeout) {
  const listeners = {};
  const page = {};
  const network = [];
  const client = {
    id: 'tab',
    type: 'window',
    postMessage(data, ports) {
      page.message({ data, ports, source: navigator.serviceWorker.controller });
    }
  };
  const clients = new Map([[client.id, client]]);
  const restart = () => runInNewContext(worker, {
    URL, Response, MessageChannel, ReadableStream, setTimeout: schedule, clearTimeout, clients,
    location: { origin: 'https://app.example' },
    addEventListener(type, listener) {
      listeners[type] = listener;
    },
    fetch(request) {
      network.push(request.url);

      return new Response(request.body);
    }
  });

  restart();
  navigator.serviceWorker = {
    controller: {
      scriptURL: 'https://app.example/sub/webrtc-sw.js',
      postMessage(data, ports) {
        listeners.message({ data, ports, source: client });
      }
    },
    register(url, { scope }) {
      assert.equal(url, 'https://app.example/sub/webrtc-sw.js');
      assert.equal(scope, 'https://app.example/sub/');
    },
    addEventListener(type, listener) {
      page[type] = listener;
    },
    removeEventListener(type) {
      delete page[type];
    }
  };

  const tab = new WebRtcServiceWorkerBridge(handler);

  assert.equal(await tab.setActiveOrigin(origin), true);

  return {
    clients, network, restart,
    setOrigin(id, value) {
      listeners.message({
        data: { type: 'WEBRTC_SET_ORIGIN', origin: value },
        source: { type: 'window', id },
        ports: []
      });
    },
    request(path, init) {
      let response;

      listeners.fetch({
        clientId: client.id,
        request: new Request(new URL(path, origin), init),
        respondWith(promise) {
          response = promise;
        }
      });

      return response;
    }
  };
}

test('isolates tabs and recovers the requesting origin after worker restart', async () => {
  const calls = [];
  const sw = await setup((request) => {
    calls.push(request);

    return { status: 200, body: new Response('media').body };
  });

  sw.setOrigin('other-tab', 'https://other.example');
  assert.equal(sw.request('https://other.example/item'), undefined);
  assert.equal(sw.request('/webrtc/info'), undefined);
  assert.equal(await (await sw.request('/video?x=1')).text(), 'media');
  sw.restart();
  assert.equal(await (await sw.request('/video?x=1')).text(), 'media');
  assert.deepEqual(calls.map(req => [req.origin, req.path]), [[origin, '/video?x=1'], [origin, '/video?x=1']]);
  sw.restart();

  const direct = await sw.request('https://other.example/item', { method: 'POST', body: 'intact' });

  assert.equal(await direct.text(), 'intact');
  assert.deepEqual(sw.network, ['https://other.example/item']);
});

test('fails closed for missing clients, mismatched origins and unavailable tunnels', async () => {
  const sw = await setup(() => Promise.resolve());

  await assert.rejects(sw.request('/upload', { method: 'POST', body: 'private' }), /unavailable/);
  sw.setOrigin('tab', 'https://stale.example');
  await assert.rejects(sw.request('https://stale.example/item'), /mismatch/);
  sw.clients.clear();
  await assert.rejects(sw.request('https://stale.example/item'), /unavailable/);
  assert.deepEqual(sw.network, []);
});

test('times out an unresponsive client without a network retry', async () => {
  const sw = await setup(() => Promise.resolve(), fn => setTimeout(fn, 1));

  sw.clients.get('tab').postMessage = () => {};
  await assert.rejects(sw.request('/slow'), /timed out/);
  sw.restart();
  await assert.rejects(sw.request('/slow'), /timed out/);
  assert.deepEqual(sw.network, []);
});

test('bounds unread data, resumes across batches and cancels upstream', async () => {
  const cancelled = Promise.withResolvers();
  const firstBatch = Promise.withResolvers();
  let chunks = 0;
  const sw = await setup(() => ({
    status: 200,
    body: new ReadableStream({
      pull(controller) {
        controller.enqueue(Uint8Array.of(++chunks));

        if (chunks === 8) {
          firstBatch.resolve();
        } else if (chunks === 32) {
          controller.close();
        }
      },
      cancel: cancelled.resolve
    }, { highWaterMark: 0 })
  }));
  const response = await sw.request('/stream');
  const reader = response.body.getReader();

  await firstBatch.promise;
  await setImmediate();
  assert.equal(chunks, 8);

  for (let i = 1; i <= 20; i++) {
    assert.equal((await reader.read()).value[0], i);
  }

  await reader.cancel();
  await cancelled.promise;
});

test('releases upstream without reading a HEAD response body', async () => {
  const cancelled = Promise.withResolvers();
  const sw = await setup(() => ({
    status: 200,
    body: new ReadableStream({
      pull: () => assert.fail('Unexpected body read'),
      cancel: cancelled.resolve
    }, { highWaterMark: 0 })
  }));
  const response = await sw.request('/item', { method: 'HEAD' });

  assert.equal(await response.text(), '');
  await cancelled.promise;
});

test('forwards abort before response headers without replaying', async () => {
  const started = Promise.withResolvers();
  const aborted = Promise.withResolvers();
  const sw = await setup((request, signal) => {
    signal.addEventListener('abort', () => aborted.resolve());
    started.resolve();

    return aborted.promise;
  });
  const controller = new AbortController();
  const response = sw.request('/slow', { signal: controller.signal });

  await started.promise;
  controller.abort();
  await assert.rejects(response, { name: 'AbortError' });
  await aborted.promise;
  assert.deepEqual(sw.network, []);
});
