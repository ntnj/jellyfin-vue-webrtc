/* eslint-disable depend/ban-dependencies */
import axios, {
  AxiosError,
  AxiosHeaders,
  CanceledError,
  type AxiosAdapter,
  type AxiosResponse,
  type InternalAxiosRequestConfig
} from 'axios';
import webrtc from './index.ts';

const defaultAdapter = axios.getAdapter(axios.defaults.adapter);

/**
 * Encodes an Axios request payload into an ArrayBuffer for DataChannel transport.
 */
async function encodeRequestBody(data: unknown, headers: AxiosHeaders): Promise<ArrayBuffer | undefined> {
  if (data === undefined || data === null) {
    return undefined;
  }

  if (data instanceof ArrayBuffer) {
    return data;
  }

  if (ArrayBuffer.isView(data)) {
    if (data.buffer instanceof ArrayBuffer && data.buffer.byteLength === data.byteLength) {
      return data.buffer;
    }

    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength).slice().buffer;
  }

  if (data instanceof FormData) {
    // Let the browser generate the multipart boundary for both the header and body.
    const multipart = new Response(data);

    headers.setContentType(multipart.headers.get('content-type'), true);

    return await multipart.arrayBuffer();
  }

  if (typeof data === 'string') {
    return new TextEncoder().encode(data).buffer;
  }

  if (data instanceof URLSearchParams) {
    return new TextEncoder().encode(data.toString()).buffer;
  }

  if (data instanceof Blob) {
    return await data.arrayBuffer();
  }

  return new TextEncoder().encode(JSON.stringify(data)).buffer;
}

/**
 * Use the browser's stream decoders and leave JSON parsing to Axios transformResponse.
 */
async function sendRequest(
  config: InternalAxiosRequestConfig,
  parsedUrl: URL,
  signal: AbortSignal
): Promise<AxiosResponse> {
  const headers = new AxiosHeaders(config.headers);
  const body = await encodeRequestBody(config.data, headers);

  signal.throwIfAborted();

  const resp = await webrtc.fetch({
    method: (config.method ?? 'GET').toUpperCase(),
    origin: parsedUrl.origin,
    path: `${parsedUrl.pathname}${parsedUrl.search}`,
    headers: Object.entries(headers.toJSON()).map(([key, value]) => [key, String(value)]),
    body
  }, signal);

  if (signal.aborted) {
    try {
      await resp.body.cancel();
    } catch {}

    signal.throwIfAborted();
  }

  const response = new Response(resp.body, { headers: resp.headers });
  const responseHeaders = new AxiosHeaders();

  response.headers.forEach((value, key) => responseHeaders.set(key, value));

  let data: ArrayBuffer | Blob | string;

  if (config.responseType === 'arraybuffer') {
    data = await response.arrayBuffer();
  } else if (config.responseType === 'blob') {
    data = await response.blob();
  } else {
    data = await response.text();
  }

  const axiosResponse: AxiosResponse = {
    data,
    status: resp.status,
    statusText: resp.statusText,
    headers: responseHeaders,
    config
  };

  if (config.validateStatus && !config.validateStatus(resp.status)) {
    throw new AxiosError(
      `Request failed with status code ${resp.status}`,
      resp.status >= 500 ? AxiosError.ERR_BAD_RESPONSE : AxiosError.ERR_BAD_REQUEST,
      config,
      undefined,
      axiosResponse
    );
  }

  return axiosResponse;
}

/**
 * Creates an Axios adapter that transparently tunnels requests over WebRTC DataChannels
 * when connected to a WebRTC-enabled Jellyfin proxy.
 */
export function createWebRtcAxiosAdapter(): AxiosAdapter {
  return async (config: InternalAxiosRequestConfig): Promise<AxiosResponse> => {
    const fullUrl = axios.getUri(config);

    if (!webrtc.shouldInterceptUrl(fullUrl)) {
      return await defaultAdapter(config);
    }

    const parsedUrl = new URL(fullUrl, location.href);
    const { signal, cancelToken, timeout } = config;

    cancelToken?.throwIfRequested();

    if (signal?.aborted) {
      throw new CanceledError(undefined, config);
    }

    const controller = new AbortController();
    const cancel = () => controller.abort(new CanceledError(cancelToken?.reason?.message, config));
    let timer: ReturnType<typeof setTimeout> | undefined;

    signal?.addEventListener?.('abort', cancel, { once: true });
    cancelToken?.subscribe(cancel);

    if (timeout && timeout > 0) {
      timer = setTimeout(() => controller.abort(new AxiosError(
        config.timeoutErrorMessage ?? `timeout of ${timeout}ms exceeded`,
        config.transitional?.clarifyTimeoutError ? AxiosError.ETIMEDOUT : AxiosError.ECONNABORTED,
        config
      )), timeout);
    }

    // Encoding Blob/FormData is not signal-aware, so cancellation must also settle the adapter.
    const canceled = new Promise<never>((_resolve, reject) => {
      controller.signal.addEventListener('abort', () => reject(controller.signal.reason as AxiosError), { once: true });
    });

    try {
      return await Promise.race([sendRequest(config, parsedUrl, controller.signal), canceled]);
    } catch (error) {
      controller.abort();
      throw error;
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener?.('abort', cancel);
      cancelToken?.unsubscribe(cancel);
    }
  };
}
