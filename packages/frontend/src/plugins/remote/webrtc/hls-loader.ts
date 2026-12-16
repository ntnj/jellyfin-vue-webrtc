/* eslint-disable unicorn/no-null -- hls.js uses null for missing network details and headers. */
import Hls, {
  type HlsConfig,
  type Loader,
  type LoaderCallbacks,
  type LoaderConfiguration,
  type LoaderContext,
  type LoaderStats
} from 'hls.js';
import webrtc from './index.ts';

/**
 * Return a transferable buffer, reusing a whole DataChannel message when possible.
 */
function combineChunks(chunks: Uint8Array[], size: number): ArrayBuffer {
  const first = chunks[0];

  if (chunks.length === 1 && first?.buffer instanceof ArrayBuffer && first.buffer.byteLength === size) {
    return first.buffer;
  }

  const combined = new Uint8Array(size);
  let offset = 0;

  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }

  return combined.buffer;
}

/**
 * hls.js uses exclusive ends and sets both offsets to zero for a whole fragment.
 */
function requestHeaders({ headers, rangeStart = 0, rangeEnd }: LoaderContext): [string, string][] {
  const pairs = Object.entries(headers ?? {});

  if (rangeEnd === undefined ? rangeStart <= 0 : rangeEnd <= rangeStart) {
    return pairs;
  }

  const result = pairs.filter(([key]) => key.toLowerCase() !== 'range');

  result.push(['Range', `bytes=${rangeStart}-${rangeEnd === undefined ? '' : rangeEnd - 1}`]);

  return result;
}

/**
 * Aborting the DataChannel may already have errored the response stream.
 */
async function cancelBody(body: ReadableStream<Uint8Array> | ReadableStreamDefaultReader<Uint8Array>): Promise<void> {
  try {
    await body.cancel();
  } catch {}
}

/**
 * Match FetchLoader: progressive loads deliver all bytes via onProgress. The
 * transmuxer can detach these buffers, so never retain them for onSuccess.
 */
async function readPayload(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal: AbortSignal,
  stats: LoaderStats,
  context: LoaderContext,
  onProgress: LoaderCallbacks<LoaderContext>['onProgress'],
  highWaterMark = Infinity
): Promise<string | ArrayBuffer> {
  const progressive = onProgress && Number.isFinite(highWaterMark) && context.responseType === 'arraybuffer';
  const chunks: Uint8Array[] = [];
  let buffered = 0;
  let next = await reader.read();

  while (!next.done) {
    signal.throwIfAborted();
    stats.loaded += next.value.byteLength;
    chunks.push(next.value);
    buffered += next.value.byteLength;

    if (progressive && buffered >= highWaterMark) {
      onProgress(stats, context, combineChunks(chunks, buffered), null);
      chunks.length = 0;
      buffered = 0;
    }

    next = await reader.read();
  }

  signal.throwIfAborted();
  stats.loading.end = performance.now();
  stats.total = stats.loaded;

  if (progressive) {
    if (buffered > 0) {
      onProgress(stats, context, combineChunks(chunks, buffered), null);
    }

    return new ArrayBuffer(0);
  }

  const combined = combineChunks(chunks, buffered);
  const data = context.responseType === 'arraybuffer' ? combined : new TextDecoder().decode(combined);

  onProgress?.(stats, context, data, null);

  return data;
}

export class WebRtcHlsLoader implements Loader<LoaderContext> {
  private readonly _fallback: Loader<LoaderContext>;
  private _cancel?: (reason: 'abort' | 'timeout' | 'destroy') => void;
  private _headers?: Headers;
  private _usingFallback = false;

  public context: LoaderContext | null = null;
  public readonly stats: LoaderStats;

  public constructor(config: HlsConfig) {
    const DefaultLoader = Hls.DefaultConfig.loader;

    this._fallback = new DefaultLoader(config);
    // hls.js captures this reference and sets stats.retry before calling load().
    this.stats = this._fallback.stats;
  }

  public destroy(): void {
    this._cancel?.('destroy');
    this._fallback.destroy();
    this.context = null;
  }

  public abort(): void {
    if (this._usingFallback) {
      this._fallback.abort();

      return;
    }

    this._cancel?.('abort');
  }

  public load(
    context: LoaderContext,
    config: LoaderConfiguration,
    callbacks: LoaderCallbacks<LoaderContext>
  ): void {
    this.context = context;

    if (!webrtc.shouldInterceptUrl(context.url)) {
      this._usingFallback = true;
      this._fallback.load(context, config, callbacks);

      return;
    }

    const { stats } = this;
    const controller = new AbortController();
    const { maxTimeToFirstByteMs, maxLoadTimeMs } = config.loadPolicy;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;

    const finish = () => {
      clearTimeout(timer);
      this._cancel = undefined;
    };

    const stop = () => {
      finish();
      controller.abort();

      if (reader) {
        void cancelBody(reader);
      }
    };

    this._cancel = (reason) => {
      stop();
      stats.aborted = true;

      if (reason === 'timeout') {
        callbacks.onTimeout(stats, context, null);
      } else if (reason === 'abort') {
        callbacks.onAbort?.(stats, context, null);
      }
    };

    const scheduleTimeout = (limit: number) => {
      clearTimeout(timer);

      if (Number.isFinite(limit) && limit > 0) {
        timer = setTimeout(() => this._cancel?.('timeout'), Math.max(0, limit - (performance.now() - stats.loading.start)));
      }
    };

    stats.loading.start = performance.now();
    scheduleTimeout(Math.min(maxTimeToFirstByteMs || Infinity, maxLoadTimeMs || Infinity));

    void (async () => {
      try {
        const parsedUrl = new URL(context.url, location.href);
        const resp = await webrtc.fetch(
          {
            method: 'GET',
            origin: parsedUrl.origin,
            path: `${parsedUrl.pathname}${parsedUrl.search}`,
            headers: requestHeaders(context)
          },
          controller.signal
        );

        if (controller.signal.aborted) {
          void cancelBody(resp.body);

          return;
        }

        stats.loading.first = performance.now();
        scheduleTimeout(maxLoadTimeMs);
        this._headers = new Headers(resp.headers);

        if (resp.status < 200 || resp.status >= 300) {
          finish();
          void cancelBody(resp.body);
          callbacks.onError({ code: resp.status, text: resp.statusText }, context, null, stats);

          return;
        }

        const length = Number(this._headers.get('content-length'));

        if (Number.isSafeInteger(length) && length > 0) {
          stats.total = length;
        }

        reader = resp.body.getReader();

        const data = await readPayload(reader, controller.signal, stats, context, callbacks.onProgress, config.highWaterMark);

        controller.signal.throwIfAborted();
        finish();
        callbacks.onSuccess({ url: context.url, data, code: resp.status }, stats, context, null);
      } catch (error) {
        if (!this._cancel) {
          return;
        }

        stop();
        callbacks.onError({ code: 0, text: error instanceof Error ? error.message : String(error) }, context, null, stats);
      } finally {
        reader?.releaseLock();
      }
    })();
  }

  public getResponseHeader(name: string): string | null {
    return this._usingFallback ? this._fallback.getResponseHeader?.(name) ?? null : this._headers?.get(name) ?? null;
  }

  public getCacheAge(): number | null {
    if (this._usingFallback) {
      return this._fallback.getCacheAge?.() ?? null;
    }

    const age = this.getResponseHeader('age');

    return age && Number.isFinite(Number(age)) ? Number(age) : null;
  }
}
