/* eslint-disable-next-line depend/ban-dependencies */
import axios from 'axios';
import Hls, { LoaderContextType } from 'hls.js';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import webrtc from '../src/plugins/remote/webrtc/index.ts';
import { WebRtcHlsLoader } from '../src/plugins/remote/webrtc/hls-loader.ts';
import { createWebRtcAxiosAdapter } from '../src/plugins/remote/webrtc/axios-adapter.ts';

vi.mock('../src/plugins/remote/webrtc/index.ts', () => ({
  default: { shouldInterceptUrl: () => true, fetch: vi.fn() }
}));

const fetch = vi.mocked(webrtc.fetch);
const origin = 'https://media.example';
const client = axios.create({ baseURL: origin, adapter: createWebRtcAxiosAdapter() });
const context = {
  type: LoaderContextType.MEDIA_FRAGMENT,
  url: `${origin}/segment?part=1`,
  responseType: 'arraybuffer',
  headers: { Accept: 'video/mp4' },
  rangeStart: 0,
  rangeEnd: 0
};
const config = {
  loadPolicy: Hls.DefaultConfig.fragLoadPolicy.default,
  timeout: 120_000,
  maxRetry: 0,
  retryDelay: 0,
  maxRetryDelay: 0
};

beforeEach(() => {
  vi.stubGlobal('location', new URL(origin));
  vi.stubGlobal('self', globalThis);
});

afterEach(() => {
  fetch.mockReset();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test.each([0, 3])('HLS rangeEnd=%i preserves stats, request and response headers', async (rangeEnd) => {
  const loader = new WebRtcHlsLoader(Hls.DefaultConfig);
  const { stats } = loader;
  const bytes = new Uint8Array([1, 2, 3]);

  stats.retry = 2;
  fetch.mockResolvedValue({
    status: 200,
    statusText: 'OK',
    headers: [['Age', '5']],
    body: new ReadableStream({
      start(controller) {
        controller.enqueue(bytes);
        controller.close();
      }
    })
  });

  const progress = vi.fn((_stats, _context, data: ArrayBuffer | string) => {
    if (data instanceof ArrayBuffer) {
      structuredClone(data, { transfer: [data] });
    }
  });
  const response = await new Promise<{ data?: unknown }>((resolve, reject) => {
    loader.load({ ...context, rangeEnd }, { ...config, highWaterMark: 3 }, {
      onSuccess: resolve,
      onProgress: progress,
      onError: reject,
      onTimeout: reject
    });
  });

  const request = fetch.mock.calls[0]![0];

  expect(request).toMatchObject({ origin, path: '/segment?part=1' });
  expect(new Headers(request.headers).get('accept')).toBe('video/mp4');
  expect(new Headers(request.headers).get('range') ?? '').toBe(rangeEnd ? 'bytes=0-2' : '');
  expect(progress).toHaveBeenCalledOnce();
  expect(bytes.byteLength).toBe(0);
  expect(response.data).toEqual(new ArrayBuffer(0));
  expect(loader.getResponseHeader('age')).toBe('5');
  loader.destroy();
  expect(loader.stats).toBe(stats);
  expect(stats).toMatchObject({ retry: 2, aborted: false, loaded: 3, total: 3 });
});

test('HLS cancels an unsuccessful response without reading it', async () => {
  const cancel = vi.fn();

  fetch.mockResolvedValue({ status: 404, statusText: 'Missing', headers: [], body: new ReadableStream({ cancel }) });

  const loader = new WebRtcHlsLoader(Hls.DefaultConfig);
  const error = await new Promise((resolve, reject) => {
    loader.load(context, config, { onError: resolve, onSuccess: reject, onTimeout: reject });
  });

  expect(error).toMatchObject({ code: 404 });
  expect(cancel).toHaveBeenCalledOnce();
});

test.each(['timeout', 'abort', 'body timeout'])('HLS %s cancels once with the correct callback', async (reason) => {
  vi.useFakeTimers();

  if (reason === 'body timeout') {
    fetch.mockResolvedValue({ status: 200, statusText: 'OK', headers: [], body: new ReadableStream() });
  } else {
    fetch.mockReturnValue(Promise.withResolvers<never>().promise);
  }

  const loader = new WebRtcHlsLoader(Hls.DefaultConfig);
  const callbacks = { onSuccess: vi.fn(), onError: vi.fn(), onAbort: vi.fn(), onTimeout: vi.fn() };

  loader.load(context, config, callbacks);

  if (reason === 'abort') {
    loader.abort();
  }

  await vi.advanceTimersByTimeAsync(config.loadPolicy.maxTimeToFirstByteMs);

  if (reason === 'body timeout') {
    expect(callbacks.onTimeout).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(config.loadPolicy.maxLoadTimeMs - config.loadPolicy.maxTimeToFirstByteMs);
  }

  loader.destroy();
  expect(fetch.mock.calls[0]![1]?.aborted).toBe(true);
  expect(callbacks.onTimeout).toHaveBeenCalledTimes(reason === 'abort' ? 0 : 1);
  expect(callbacks.onAbort).toHaveBeenCalledTimes(reason === 'abort' ? 1 : 0);
  expect(callbacks.onError).not.toHaveBeenCalled();
});

test('Axios uses matching multipart bytes and boundary and decodes JSON once', async () => {
  const form = new FormData();

  form.set('title', 'Example');
  fetch.mockResolvedValue({ status: 200, statusText: 'OK', headers: [], body: new Response('"42"').body! });

  const response = await client.post('/item', form, { params: { id: 7 } });
  const request = fetch.mock.calls[0]![0];
  const decoded = await new Response(request.body, { headers: request.headers }).formData();

  expect(request).toMatchObject({ origin, path: '/item?id=7', method: 'POST' });
  expect(decoded.get('title')).toBe('Example');
  expect(response.data).toBe('42');
});

test('Axios timeout and user cancellation abort the transport', async () => {
  fetch.mockReturnValue(Promise.withResolvers<never>().promise);
  await expect(client.get('/item', { timeout: 10 })).rejects.toMatchObject({ code: 'ECONNABORTED' });
  expect(fetch.mock.calls[0]![1]?.aborted).toBe(true);

  const controller = new AbortController();
  const request = client.get('/item', { signal: controller.signal });

  await Promise.resolve();
  controller.abort();
  await expect(request).rejects.toMatchObject({ code: 'ERR_CANCELED' });
  expect(fetch.mock.calls[1]![1]?.aborted).toBe(true);
});
