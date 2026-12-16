export interface WebRtcBridgeFetchRequest {
  origin: string;
  method: string;
  path: string;
  headers: [string, string][];
  body?: ArrayBuffer;
}

export interface WebRtcBridgeFetchResponse {
  status: number;
  statusText: string;
  headers: [string, string][];
  body: ReadableStream<Uint8Array>;
}

type FetchHandler = (
  req: WebRtcBridgeFetchRequest,
  signal: AbortSignal
) => Promise<WebRtcBridgeFetchResponse | undefined>;

interface SwMessage {
  type: string;
  request?: WebRtcBridgeFetchRequest;
}

/**
 * Extracts a standalone ArrayBuffer suitable for zero-copy structured cloning.
 */
function toTransferableBuffer(chunk: Uint8Array): ArrayBuffer {
  if (
    chunk.buffer instanceof ArrayBuffer
    && chunk.byteOffset === 0
    && chunk.byteLength === chunk.buffer.byteLength
  ) {
    return chunk.buffer;
  }

  const copy = new Uint8Array(chunk.byteLength);

  copy.set(chunk);

  return copy.buffer;
}

export class WebRtcServiceWorkerBridge {
  private _registered = false;
  private _activeOrigin: string | undefined;
  private readonly _handler: FetchHandler;

  private readonly _sendOriginToWorker = async (worker: ServiceWorker): Promise<boolean> => {
    const origin = this._activeOrigin ?? '';
    const { port1, port2 } = new MessageChannel();
    const { promise, resolve } = Promise.withResolvers<boolean>();
    const timeout = setTimeout(() => resolve(false), 2000);

    port1.addEventListener('message', ({ data }: MessageEvent<{ type: string; origin: string } | undefined>) => {
      resolve(data?.type === 'WEBRTC_ORIGIN_ACK' && data.origin === origin);
    });
    port1.start();

    try {
      worker.postMessage({ type: 'WEBRTC_SET_ORIGIN', origin }, [port2]);

      return await promise && worker === navigator.serviceWorker.controller;
    } catch {
      return false;
    } finally {
      clearTimeout(timeout);
      port1.close();
    }
  };

  private readonly _handleMessage = (event: MessageEvent<SwMessage | undefined>): void => {
    const { data, source } = event;
    const port = event.ports[0];

    if (!port || !source || !Object.is(source, navigator.serviceWorker.controller)) {
      return;
    }

    if (data?.type === 'WEBRTC_GET_ORIGIN') {
      port.postMessage({ type: 'WEBRTC_ORIGIN_ACK', origin: this._activeOrigin ?? '' });
      port.close();

      return;
    }

    if (data?.type === 'WEBRTC_FETCH' && data.request) {
      void this._serveRequest(port, data.request);
    }
  };

  private readonly _serveRequest = async (port: MessagePort, request: WebRtcBridgeFetchRequest): Promise<void> => {
    const abort = new AbortController();
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;

    const cancel = async () => {
      abort.abort();
      port.close();

      try {
        await reader?.cancel();
      } catch {
        // Aborting the tunnel can already have errored the stream.
      }
    };

    const fail = (error: unknown) => {
      if (abort.signal.aborted) {
        return;
      }

      port.postMessage({
        type: 'ERROR',
        error: error instanceof Error ? error.message : String(error)
      });
      void cancel();
    };

    // The worker requests another batch only after receiving the preceding one.
    const pull = async (stream: ReadableStreamDefaultReader<Uint8Array>, count: number) => {
      try {
        for (let i = 0; i < count; i++) {
          const { done, value } = await stream.read();

          if (done) {
            port.postMessage({ type: 'END' });
            port.close();

            return;
          }

          const buffer = toTransferableBuffer(value);

          port.postMessage({ type: 'CHUNK', chunk: buffer }, [buffer]);
        }
      } catch (error) {
        fail(error);
      }
    };

    port.addEventListener('message', ({ data }: MessageEvent<{ type: string; count: number }>) => {
      if (data.type === 'ABORT') {
        void cancel();
      } else if (data.type === 'PULL' && reader) {
        void pull(reader, data.count);
      }
    });
    port.addEventListener('messageerror', () => void cancel());
    port.start();

    try {
      if (!request.origin || request.origin !== this._activeOrigin) {
        throw new Error('WebRTC request origin mismatch');
      }

      const response = await this._handler(request, abort.signal);

      if (!response) {
        throw new Error('WebRTC tunnel unavailable');
      }

      reader = response.body.getReader();

      if (abort.signal.aborted) {
        await cancel();

        return;
      }

      if (request.origin !== this._activeOrigin) {
        throw new Error('WebRTC request cancelled');
      }

      port.postMessage({
        type: 'HEADERS',
        status: response.status,
        statusText: response.statusText,
        headers: response.headers
      });
    } catch (error) {
      fail(error);
    }
  };

  private readonly _getController = async (): Promise<ServiceWorker> => {
    const sw = navigator.serviceWorker;
    // Vite's relative production build puts this module in <app>/assets/.
    const base = import.meta.env.BASE_URL;
    const scope = new URL(base === './' ? '../' : base, import.meta.url);
    const script = new URL('webrtc-sw.js', scope);
    const { promise, resolve, reject } = Promise.withResolvers<ServiceWorker>();
    const timeout = setTimeout(() => reject(new Error('WebRTC worker registration timed out')), 5000);
    const check = () => {
      if (sw.controller?.scriptURL === script.href) {
        resolve(sw.controller);
      }
    };

    try {
      if (!this._registered) {
        await Promise.race([sw.register(script.href, { scope: scope.href }), promise]);
        this._registered = true;
      }

      sw.addEventListener('controllerchange', check);
      check();

      return await promise;
    } finally {
      clearTimeout(timeout);
      sw.removeEventListener('controllerchange', check);
    }
  };

  public readonly setActiveOrigin = async (origin: string | undefined): Promise<boolean> => {
    this._activeOrigin = origin;

    if (!('serviceWorker' in navigator)) {
      return false;
    }

    try {
      const worker = await this._getController();

      return await this._sendOriginToWorker(worker) && origin === this._activeOrigin;
    } catch (error) {
      console.warn('[WebRTC] Service Worker bridge unavailable:', error);

      return false;
    }
  };

  public constructor(handler: FetchHandler) {
    this._handler = handler;

    // Already-controlled pages must answer cold-start queries even when inactive.
    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.addEventListener('message', this._handleMessage);
      navigator.serviceWorker.addEventListener('controllerchange', () => {
        const worker = navigator.serviceWorker.controller;

        if (worker && this._registered) {
          void this._sendOriginToWorker(worker);
        }
      });
    }
  }
}
