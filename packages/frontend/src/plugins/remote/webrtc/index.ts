import { computed, ref } from 'vue';
import { sealed } from '@jellyfin-vue/shared/validation';
import {
  WebRtcServiceWorkerBridge,
  type WebRtcBridgeFetchRequest,
  type WebRtcBridgeFetchResponse
} from './sw-bridge.ts';

export type WebRtcConnectionStatus = 'disconnected' | 'connecting' | 'connected' | 'failed';

export interface WebRtcWebSocketHandle {
  send: (data: string | ArrayBuffer) => void;
  close: () => void;
}

export interface WebRtcProbeResult {
  serverUrl: string;
  iceServers?: RTCIceServer[];
}

interface WebRtcInfoPayload {
  iceServers?: RTCIceServer[];
}

interface DcResponseMeta {
  status: number;
  statusText: string;
  headers: [string, string][];
}

interface DcControlMsg {
  eof?: boolean;
  error?: string;
}

interface DcWsStatusMsg {
  open?: boolean;
  error?: string;
}

interface SemaphoreWaiter {
  resolve: (release: () => void) => void;
  reject: (err: Error) => void;
  cleanup: () => void;
}

const DEFAULT_ICE_SERVERS: RTCIceServer[] = [
  { urls: 'stun:stun.l.google.com:19302' }
];
const UPLOAD_CHUNK_SIZE = 32 * 1024;
const BUFFER_LIMIT = 1024 * 1024;
const ICE_GATHER_TIMEOUT_MS = 2500;
const HANDSHAKE_TIMEOUT_MS = 30_000;
const CHANNEL_OPEN_TIMEOUT_MS = 15_000;
const PROBE_TIMEOUT_MS = 15_000;
const HEARTBEAT_INTERVAL_MS = 15_000;
const DISCONNECT_GRACE_MS = 5000;
const MAX_RECONNECT_DELAY_MS = 8000;
const MAX_CONCURRENT_HTTP_CHANNELS = 16;

/**
 * Strips trailing slashes without backtracking regexes.
 */
function stripTrailingSlashes(value: string): string {
  let end = value.length;

  while (end > 0 && value.codePointAt(end - 1) === 47) {
    end -= 1;
  }

  return value.slice(0, end);
}

/**
 * Checks whether a path must bypass the WebRTC tunnel and use plain HTTP signaling/discovery.
 */
export function isWebRtcBypassPath(pathname: string): boolean {
  const lower = stripTrailingSlashes(pathname.toLowerCase());

  return lower.endsWith('/webrtc/info')
    || lower.endsWith('/webrtc/offer');
}

/**
 * Builds candidate URLs for scheme-less or scheme-qualified server addresses.
 */
function buildProbeCandidates(rawUrl: string): string[] {
  const trimmed = stripTrailingSlashes(rawUrl.trim());

  if (!trimmed) {
    return [];
  }

  if (/^https?:\/\//i.test(trimmed)) {
    return [trimmed];
  }

  return [`https://${trimmed}`, `http://${trimmed}`];
}

/**
 * Safely parses a URL string and returns its origin.
 */
function getOriginSafe(url: string): string | undefined {
  try {
    return new URL(url).origin;
  } catch {
    return undefined;
  }
}

/**
 * Stop waiting without cancelling a shared operation (e.g. another request's handshake).
 */
async function abortable<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return await operation;
  }

  signal.throwIfAborted();

  return await new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason instanceof Error ? signal.reason : new DOMException('Aborted', 'AbortError'));

    signal.addEventListener('abort', abort, { once: true });
    void operation.then(resolve, reject).finally(() => signal.removeEventListener('abort', abort));
  });
}

/**
 * Resolves when ICE candidate gathering finishes or the timeout elapses.
 */
async function waitForIceGathering(pc: RTCPeerConnection, timeoutMs: number): Promise<void> {
  if (pc.iceGatheringState === 'complete') {
    return;
  }

  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      pc.removeEventListener('icegatheringstatechange', onStateChange);
      resolve();
    }, timeoutMs);

    const onStateChange = () => {
      if (pc.iceGatheringState !== 'complete') {
        return;
      }

      clearTimeout(timer);
      pc.removeEventListener('icegatheringstatechange', onStateChange);
      resolve();
    };

    pc.addEventListener('icegatheringstatechange', onStateChange);
  });
}

/**
 * Sends request metadata and optional chunked binary body across an open DataChannel.
 */
function sendHttpRequestOverChannel(
  dc: RTCDataChannel,
  req: WebRtcBridgeFetchRequest,
  maxMessageSize: number,
  fail: (error: Error) => void
): void {
  const hasBody = Boolean(req.body && req.body.byteLength > 0);

  dc.send(JSON.stringify({
    method: req.method,
    path: req.path,
    headers: req.headers,
    hasBody,
    responseWindow: BUFFER_LIMIT
  }));

  if (hasBody && req.body) {
    const bytes = new Uint8Array(req.body);
    const chunkSize = Math.min(UPLOAD_CHUNK_SIZE, maxMessageSize || UPLOAD_CHUNK_SIZE);
    let offset = 0;

    dc.bufferedAmountLowThreshold = BUFFER_LIMIT / 4;

    const pump = () => {
      try {
        while (offset < bytes.byteLength) {
          if (dc.bufferedAmount >= BUFFER_LIMIT) {
            dc.addEventListener('bufferedamountlow', pump, { once: true });

            return;
          }

          dc.send(bytes.subarray(offset, offset + chunkSize));
          offset += chunkSize;
        }

        dc.send(JSON.stringify({ eof: true }));
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    };

    pump();
  }
}

/**
 * Safely closes a DataChannel if it is currently connecting or open.
 */
function closeDataChannel(dc: RTCDataChannel): void {
  if (dc.readyState === 'open' || dc.readyState === 'connecting') {
    try {
      dc.close();
    } catch {}
  }
}

@sealed
class RemotePluginWebRTC {
  private _pc: RTCPeerConnection | undefined;
  private _peerLifetime: AbortController | undefined;
  private _connectPromise: Promise<boolean> | undefined;
  private _targetIceServers: RTCIceServer[] | undefined;
  private _reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private _disconnectGraceTimer: ReturnType<typeof setTimeout> | undefined;
  private _heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  private _missedPongs = 0;
  private _reconnectAttempt = 0;
  private _channelSeq = 0;
  private _activeHttpSlots = 0;
  private readonly _slotWaiters: SemaphoreWaiter[] = [];

  private readonly _status = ref<WebRtcConnectionStatus>('disconnected');
  private readonly _activeServerUrl = ref<string | undefined>();
  private readonly _bytesReceived = ref(0);
  private readonly _swBridge: WebRtcServiceWorkerBridge;

  private readonly _clearTimers = (): void => {
    if (this._reconnectTimer !== undefined) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = undefined;
    }

    if (this._disconnectGraceTimer !== undefined) {
      clearTimeout(this._disconnectGraceTimer);
      this._disconnectGraceTimer = undefined;
    }

    if (this._heartbeatTimer !== undefined) {
      clearInterval(this._heartbeatTimer);
      this._heartbeatTimer = undefined;
    }

    this._missedPongs = 0;
  };

  private readonly _teardownPeer = (): void => {
    const pc = this._pc;
    const lifetime = this._peerLifetime;

    this._pc = undefined;
    this._peerLifetime = undefined;
    this._connectPromise = undefined;
    lifetime?.abort();

    if (pc) {
      try {
        pc.close();
      } catch {}
    }
  };

  private readonly _startHeartbeat = (pc: RTCPeerConnection, dc: RTCDataChannel): void => {
    this._missedPongs = 0;

    dc.addEventListener('message', (event: MessageEvent) => {
      if (this._pc !== pc || typeof event.data !== 'string') {
        return;
      }

      try {
        const msg = JSON.parse(event.data) as { type?: string };

        if (msg.type === 'pong') {
          this._missedPongs = 0;
        }
      } catch {}
    });

    this._heartbeatTimer = setInterval(() => {
      if (this._pc !== pc || dc.readyState !== 'open') {
        return;
      }

      if (this._missedPongs >= 2) {
        console.warn('[WebRTC] Heartbeat timed out; reconnecting peer');
        this._handlePeerLost(pc);

        return;
      }

      this._missedPongs += 1;

      try {
        dc.send(JSON.stringify({ type: 'ping', ts: Date.now() }));
      } catch {
        this._handlePeerLost(pc);
      }
    }, HEARTBEAT_INTERVAL_MS);
  };

  private readonly _handlePeerLost = (pc: RTCPeerConnection): void => {
    if (this._pc !== pc) {
      return;
    }

    this._clearTimers();
    this._teardownPeer();
    this._status.value = 'failed';
    this._scheduleReconnect();
  };

  private readonly _scheduleReconnect = (): void => {
    if (!this._activeServerUrl.value || this._connectPromise || this._reconnectTimer !== undefined) {
      return;
    }

    const delay = Math.min(1000 * (2 ** this._reconnectAttempt), MAX_RECONNECT_DELAY_MS);

    this._reconnectAttempt += 1;
    console.info(`[WebRTC] Scheduling reconnect in ${delay}ms...`);

    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = undefined;

      if (this._activeServerUrl.value) {
        void this.connect(this._activeServerUrl.value, this._targetIceServers);
      }
    }, delay);
  };

  private readonly _acquireHttpSlot = async (signal?: AbortSignal): Promise<() => void> => {
    if (signal?.aborted) {
      throw new DOMException('Request aborted', 'AbortError');
    }

    const makeReleaser = () => {
      let released = false;

      return () => {
        if (released) {
          return;
        }

        released = true;
        this._activeHttpSlots = Math.max(0, this._activeHttpSlots - 1);

        const next = this._slotWaiters.shift();

        if (next) {
          next.cleanup();
          this._activeHttpSlots += 1;
          next.resolve(makeReleaser());
        }
      };
    };

    if (this._activeHttpSlots < MAX_CONCURRENT_HTTP_CHANNELS) {
      this._activeHttpSlots += 1;

      return makeReleaser();
    }

    return await new Promise<() => void>((resolve, reject) => {
      const onAbort = () => {
        const idx = this._slotWaiters.indexOf(waiter);

        if (idx !== -1) {
          this._slotWaiters.splice(idx, 1);
        }

        reject(new DOMException('Request aborted', 'AbortError'));
      };

      const waiter: SemaphoreWaiter = {
        resolve,
        reject,
        cleanup: () => {
          signal?.removeEventListener('abort', onAbort);
        }
      };

      signal?.addEventListener('abort', onAbort, { once: true });
      this._slotWaiters.push(waiter);
    });
  };

  public readonly status = computed(() => this._status.value);
  public readonly isConnected = computed(() => this._status.value === 'connected');
  public readonly activeServerUrl = computed(() => this._activeServerUrl.value);
  public readonly activeServerOrigin = computed(() =>
    this._activeServerUrl.value ? getOriginSafe(this._activeServerUrl.value) : undefined
  );

  public readonly bytesReceived = computed(() => this._bytesReceived.value);

  /**
   * Returns true if the URL targets the active (or reconnecting) WebRTC server
   * and is not a signaling/discovery bypass endpoint.
   */
  public readonly shouldInterceptUrl = (rawUrl: string): boolean => {
    const targetOrigin = this.activeServerOrigin.value;

    if (!targetOrigin) {
      return false;
    }

    if (this._status.value === 'disconnected') {
      return false;
    }

    try {
      const parsed = new URL(rawUrl, location.href);

      return parsed.origin === targetOrigin && !isWebRtcBypassPath(parsed.pathname);
    } catch {
      return false;
    }
  };

  /**
   * Waits for an in-flight WebRTC handshake (or kicks off an immediate reconnect if lost).
   */
  public readonly waitUntilReady = async (): Promise<boolean> => {
    if (this._status.value === 'connected') {
      return true;
    }

    if (this._connectPromise) {
      return await this._connectPromise;
    }

    if (this._activeServerUrl.value && this._status.value === 'failed') {
      if (this._reconnectTimer !== undefined) {
        clearTimeout(this._reconnectTimer);
        this._reconnectTimer = undefined;
      }

      return await this.connect(this._activeServerUrl.value, this._targetIceServers);
    }

    return false;
  };

  /**
   * Probes a candidate server's `/webrtc/info` endpoint to detect WebRTC proxy support
   * independently of any upstream application APIs.
   */
  public readonly probeServer = async (rawUrl: string): Promise<WebRtcProbeResult | undefined> => {
    for (const candidate of buildProbeCandidates(rawUrl)) {
      const origin = getOriginSafe(candidate);

      if (!origin) {
        continue;
      }

      try {
        const resp = await fetch(`${origin}/webrtc/info`, {
          headers: { Accept: 'application/json' },
          signal: AbortSignal.timeout(PROBE_TIMEOUT_MS)
        });

        if (!resp.ok) {
          continue;
        }

        const data = await resp.json() as WebRtcInfoPayload;

        if (Array.isArray(data.iceServers)) {
          return {
            serverUrl: candidate,
            iceServers: data.iceServers
          };
        }
      } catch {
        // Not a WebRTC proxy (or scheme unreachable); try next candidate
      }
    }

    return undefined;
  };

  /**
   * Establishes a P2P WebRTC PeerConnection with the Go proxy using HTTP SDP signaling.
   */
  public readonly connect = async (
    serverUrl: string,
    iceServers?: RTCIceServer[]
  ): Promise<boolean> => {
    const normalized = stripTrailingSlashes(serverUrl);

    if (this._status.value === 'connected' && this._activeServerUrl.value === normalized) {
      return true;
    }

    if (this._connectPromise && this._activeServerUrl.value === normalized) {
      return await this._connectPromise;
    }

    this._clearTimers();
    this._teardownPeer();

    if (this._activeServerUrl.value !== normalized) {
      this._reconnectAttempt = 0;
    }

    const lifetime = new AbortController();
    const { signal } = lifetime;
    const timeout = setTimeout(() => {
      lifetime.abort(new DOMException('WebRTC handshake timed out', 'TimeoutError'));
    }, HANDSHAKE_TIMEOUT_MS);

    this._peerLifetime = lifetime;
    this._targetIceServers = iceServers;
    this._activeServerUrl.value = normalized;
    this._status.value = 'connecting';

    const origin = getOriginSafe(normalized);
    const swReadyPromise = this._swBridge.setActiveOrigin(origin);

    const negotiate = async (): Promise<void> => {
      const pc = new RTCPeerConnection({
        iceServers: iceServers ?? DEFAULT_ICE_SERVERS
      });

      this._pc = pc;

      const controlChannel = pc.createDataChannel('control', { ordered: true });
      const controlOpenPromise = new Promise<void>((resolve) => {
        controlChannel.addEventListener('open', () => resolve(), { once: true });
      });

      controlChannel.addEventListener('error', () => this._handlePeerLost(pc), { once: true });
      controlChannel.addEventListener('close', () => this._handlePeerLost(pc), { once: true });

      pc.addEventListener('iceconnectionstatechange', () => {
        if (this._pc !== pc) {
          return;
        }

        console.debug(`[WebRTC] ICE state -> ${pc.iceConnectionState}`);
      });

      pc.addEventListener('connectionstatechange', () => {
        if (this._pc !== pc) {
          return;
        }

        if (pc.connectionState === 'connected') {
          if (this._disconnectGraceTimer !== undefined) {
            clearTimeout(this._disconnectGraceTimer);
            this._disconnectGraceTimer = undefined;
          }

          return;
        }

        if (pc.connectionState === 'disconnected') {
          this._disconnectGraceTimer ??= setTimeout(() => {
            this._disconnectGraceTimer = undefined;

            if (this._pc === pc && pc.connectionState === 'disconnected') {
              this._handlePeerLost(pc);
            }
          }, DISCONNECT_GRACE_MS);

          return;
        }

        if (pc.connectionState === 'failed' || pc.connectionState === 'closed') {
          this._handlePeerLost(pc);
        }
      });

      const offer = await pc.createOffer();

      await pc.setLocalDescription(offer);
      await waitForIceGathering(pc, ICE_GATHER_TIMEOUT_MS);

      signal.throwIfAborted();

      if (!pc.localDescription) {
        throw new Error('Missing WebRTC local description');
      }

      const offerEndpoint = origin ? `${origin}/webrtc/offer` : `${normalized}/webrtc/offer`;
      const resp = await fetch(offerEndpoint, {
        signal,
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          sdp: pc.localDescription.sdp,
          type: pc.localDescription.type
        })
      });

      if (!resp.ok) {
        throw new Error(`WebRTC offer rejected with HTTP ${resp.status}`);
      }

      const answer = await resp.json() as { sdp: string; type: RTCSdpType };

      signal.throwIfAborted();
      await pc.setRemoteDescription({
        sdp: answer.sdp,
        type: answer.type
      });

      await Promise.all([controlOpenPromise, swReadyPromise]);
      signal.throwIfAborted();
      this._startHeartbeat(pc, controlChannel);
    };

    /*
     * A previous offer may settle after switching servers (even back to the same URL).
     * Only the attempt owning this lifetime may update the active peer or retry.
     */
    this._connectPromise = (async () => {
      try {
        await abortable(negotiate(), signal);
        signal.throwIfAborted();
        this._connectPromise = undefined;
        this._reconnectAttempt = 0;
        this._status.value = 'connected';
        console.info(`[WebRTC] Tunnel connected to ${origin}`);

        return true;
      } catch (error) {
        if (this._peerLifetime !== lifetime) {
          return false;
        }

        console.error('[WebRTC] Connection failed:', error);
        this._clearTimers();
        this._teardownPeer();
        this._status.value = 'failed';
        this._scheduleReconnect();

        return false;
      } finally {
        clearTimeout(timeout);
      }
    })();

    return await this._connectPromise;
  };

  public readonly disconnect = (nextStatus: WebRtcConnectionStatus = 'disconnected'): void => {
    this._clearTimers();
    this._teardownPeer();

    this._targetIceServers = undefined;
    this._reconnectAttempt = 0;
    this._activeServerUrl.value = undefined;
    this._status.value = nextStatus;

    void this._swBridge.setActiveOrigin(undefined);
  };

  /**
   * Executes an HTTP request over a dedicated WebRTC DataChannel with bounded concurrency,
   * streaming response, and immediate upstream cancellation when aborted or stream-cancelled.
   */
  public readonly fetch = async (
    req: WebRtcBridgeFetchRequest,
    signal?: AbortSignal
  ): Promise<WebRtcBridgeFetchResponse> => {
    signal?.throwIfAborted();

    const ready = await abortable(this.waitUntilReady(), signal);
    const pc = this._pc;
    const lifetime = this._peerLifetime;

    if (!ready || !pc || !lifetime || this._status.value !== 'connected'
      || req.origin !== this.activeServerOrigin.value) {
      throw new Error('WebRTC peer is not connected to the requested server');
    }

    const requestSignal = signal ? AbortSignal.any([signal, lifetime.signal]) : lifetime.signal;
    const releaseSlot = await this._acquireHttpSlot(requestSignal);

    try {
      requestSignal.throwIfAborted();

      const id = ++this._channelSeq;
      const dc = pc.createDataChannel(`http:${id}`, { ordered: true });

      dc.binaryType = 'arraybuffer';

      return await new Promise<WebRtcBridgeFetchResponse>((resolve, reject) => {
        let headersReceived = false;
        let finished = false;
        let uncreditedBytes = 0;
        let streamController: ReadableStreamDefaultController<Uint8Array> | undefined;

        const finishAll = () => {
          finished = true;
          clearTimeout(openTimer);
          requestSignal.removeEventListener('abort', onAbort);
          closeDataChannel(dc);
          releaseSlot();
        };

        const fail = (err: Error) => {
          if (finished) {
            return;
          }

          finishAll();

          if (!headersReceived) {
            reject(err);
          } else if (streamController) {
            try {
              streamController.error(err);
            } catch {}
          }
        };

        const complete = () => {
          if (finished) {
            return;
          }

          finishAll();

          if (streamController) {
            try {
              streamController.close();
            } catch {}
          }
        };

        const onAbort = () => {
          fail(new DOMException('Request aborted', 'AbortError'));
        };

        const openTimer = setTimeout(() => {
          fail(new Error('WebRTC HTTP DataChannel open timed out'));
        }, CHANNEL_OPEN_TIMEOUT_MS);

        const handleStringMessage = (raw: string) => {
          if (!headersReceived) {
            const parsed = JSON.parse(raw) as DcResponseMeta & DcControlMsg;

            if (parsed.error) {
              fail(new Error(parsed.error));

              return;
            }

            if (!Number.isSafeInteger(parsed.status) || !Array.isArray(parsed.headers)) {
              throw new TypeError('Invalid WebRTC HTTP response metadata');
            }

            const stream = new ReadableStream<Uint8Array>({
              start: (controller) => {
                streamController = controller;
              },
              pull: (controller) => {
                if (finished) {
                  return;
                }

                // Only acknowledge bytes consumed by the reader, not bytes still queued.
                const queued = BUFFER_LIMIT - (controller.desiredSize ?? 0);
                const credit = uncreditedBytes - queued;

                if (credit >= BUFFER_LIMIT / 2) {
                  try {
                    dc.send(JSON.stringify({ credit }));
                    uncreditedBytes -= credit;
                  } catch (error) {
                    fail(error instanceof Error ? error : new Error(String(error)));
                  }
                }
              },
              cancel: () => {
                if (!finished) {
                  finishAll();
                }
              }
            }, new ByteLengthQueuingStrategy({ highWaterMark: BUFFER_LIMIT }));

            headersReceived = true;
            resolve({
              status: parsed.status,
              statusText: parsed.statusText,
              headers: parsed.headers,
              body: stream
            });

            return;
          }

          const ctrl = JSON.parse(raw) as DcControlMsg;

          if (ctrl.error) {
            fail(new Error(ctrl.error));
          } else if (ctrl.eof) {
            complete();
          }
        };

        requestSignal.addEventListener('abort', onAbort, { once: true });

        dc.addEventListener('open', () => {
          clearTimeout(openTimer);

          if (finished) {
            closeDataChannel(dc);

            return;
          }

          try {
            sendHttpRequestOverChannel(dc, req, pc.sctp?.maxMessageSize ?? 0, fail);
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)));
          }
        }, { once: true });

        dc.addEventListener('message', (event: MessageEvent) => {
          if (finished) {
            return;
          }

          try {
            if (typeof event.data === 'string') {
              handleStringMessage(event.data);

              return;
            }

            if (!(event.data instanceof ArrayBuffer) || !streamController) {
              throw new Error('Unexpected WebRTC HTTP body message');
            }

            const chunk = new Uint8Array(event.data);

            uncreditedBytes += chunk.byteLength;

            if (uncreditedBytes > BUFFER_LIMIT) {
              throw new Error('WebRTC peer exceeded the response window');
            }

            this._bytesReceived.value += chunk.byteLength;
            streamController.enqueue(chunk);
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)));
          }
        });

        dc.addEventListener('error', () => {
          fail(new Error('WebRTC HTTP DataChannel error'));
        });

        dc.addEventListener('close', () => {
          if (!finished) {
            fail(new Error('WebRTC HTTP DataChannel closed unexpectedly'));
          }
        });
      });
    } catch (error) {
      releaseSlot();
      throw error;
    }
  };

  /**
   * Opens a WebSocket tunnel over a dedicated WebRTC DataChannel.
   */
  public readonly openWebSocket = (
    pathAndQuery: string,
    callbacks: {
      onOpen?: () => void;
      onMessage?: (data: string) => void;
      onClose?: () => void;
      onError?: (err: Error) => void;
    }
  ): WebRtcWebSocketHandle | undefined => {
    const pc = this._pc;

    if (!pc || this._status.value !== 'connected') {
      return undefined;
    }

    const id = ++this._channelSeq;
    const dc = pc.createDataChannel(`ws:${id}`, { ordered: true });
    let opened = false;
    let closed = false;

    const fail = (error: Error) => {
      if (closed) {
        return;
      }

      callbacks.onError?.(error);
      closeDataChannel(dc);
    };
    const timeout = setTimeout(() => {
      fail(new Error('WebRTC WebSocket open timed out'));
    }, CHANNEL_OPEN_TIMEOUT_MS);

    dc.addEventListener('open', () => {
      try {
        dc.send(JSON.stringify({ path: pathAndQuery }));
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    }, { once: true });

    dc.addEventListener('message', (event: MessageEvent) => {
      if (closed || typeof event.data !== 'string') {
        return;
      }

      if (!opened) {
        let status: DcWsStatusMsg | undefined;

        try {
          status = JSON.parse(event.data) as DcWsStatusMsg | undefined;
        } catch {
          fail(new Error('Invalid WebRTC WebSocket response'));

          return;
        }

        clearTimeout(timeout);

        if (status?.open) {
          opened = true;
          callbacks.onOpen?.();
        } else {
          fail(new Error(status?.error ?? 'WebRTC WebSocket rejected'));
        }

        return;
      }

      callbacks.onMessage?.(event.data);
    });

    dc.addEventListener('close', () => {
      clearTimeout(timeout);

      if (closed) {
        return;
      }

      closed = true;
      callbacks.onClose?.();
    });

    dc.addEventListener('error', () => {
      fail(new Error('WebRTC WS DataChannel error'));
    });

    return {
      send: (data: string | ArrayBuffer) => {
        if (closed || dc.readyState !== 'open' || !opened) {
          return;
        }

        try {
          if (typeof data === 'string') {
            dc.send(data);
          } else {
            dc.send(new Uint8Array(data));
          }
        } catch (error) {
          fail(error instanceof Error ? error : new Error(String(error)));
        }
      },
      close: () => {
        closed = true;
        clearTimeout(timeout);
        closeDataChannel(dc);
      }
    };
  };

  public constructor() {
    this._swBridge = new WebRtcServiceWorkerBridge(this.fetch);
  }
}

const RemotePluginWebRTCInstance = new RemotePluginWebRTC();

export default RemotePluginWebRTCInstance;
