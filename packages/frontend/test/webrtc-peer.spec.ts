import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import webrtc from '../src/plugins/remote/webrtc/index.ts';

const server = 'https://proxy.invalid';
const request = { origin: server, method: 'GET', path: '/sample', headers: [] };
const offer = vi.fn<typeof fetch>();
const peers: Peer[] = [];

class Channel extends EventTarget {
  public readyState = 'open';
  public bufferedAmount = 0;
  public readonly sent: (string | Uint8Array)[] = [];

  public send(data: string | Uint8Array): void {
    this.sent.push(data);

    if (typeof data !== 'string') {
      this.bufferedAmount += data.byteLength;
    }
  }

  public receive(data: string | ArrayBuffer): void {
    this.dispatchEvent(new MessageEvent('message', { data }));
  }

  public close(): void {
    this.readyState = 'closed';
    this.dispatchEvent(new Event('close'));
  }
}

class Peer extends EventTarget {
  public readonly iceGatheringState = 'complete';
  public localDescription?: RTCSessionDescriptionInit;
  public readonly control = new Channel();
  public readonly http = new Channel();
  public readonly sctp = { maxMessageSize: 16 * 1024 };
  public readonly config: RTCConfiguration;
  public closed = false;

  public constructor(config: RTCConfiguration) {
    super();
    this.config = config;
    peers.push(this);
  }

  public createDataChannel(label: string): Channel {
    if (label === 'control') {
      return this.control;
    }

    queueMicrotask(() => this.http.dispatchEvent(new Event('open')));

    return this.http;
  }

  public createOffer(): RTCSessionDescriptionInit {
    return { type: 'offer', sdp: 'test' };
  }

  public setLocalDescription(offerDescription: RTCSessionDescriptionInit): void {
    this.localDescription = offerDescription;
  }

  public setRemoteDescription(): void {
    this.control.dispatchEvent(new Event('open'));
  }

  public close(): void {
    this.closed = true;
  }
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal('RTCPeerConnection', Peer);
  vi.stubGlobal('fetch', offer);
  offer.mockReset().mockImplementation(() => Promise.resolve(Response.json({ type: 'answer', sdp: 'test' })));
});

afterEach(() => {
  webrtc.disconnect();
  peers.length = 0;
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

test('an explicit empty ICE list survives automatic retry after a rejected offer', async () => {
  offer.mockResolvedValueOnce(Response.json({}, { status: 503 }));
  expect(await webrtc.connect(server, [])).toBe(false);
  await vi.advanceTimersByTimeAsync(1000);
  expect(webrtc.isConnected.value).toBe(true);
  expect(peers.map(peer => peer.config.iceServers)).toEqual([[], []]);

  peers[1]!.control.close();
  expect(webrtc.status.value).toBe('failed');
  await vi.advanceTimersByTimeAsync(1000);
  expect(webrtc.isConnected.value).toBe(true);
});

test('a stale offer cannot close a new peer or send a request to the wrong server', async () => {
  const pending = Promise.withResolvers<Response>();

  offer.mockReturnValueOnce(pending.promise);

  const first = webrtc.connect(server);

  await vi.advanceTimersByTimeAsync(0);
  expect(await webrtc.connect('https://other.invalid')).toBe(true);
  expect(offer.mock.calls[0]?.[1]?.signal?.aborted).toBe(true);
  pending.resolve(Response.json({}, { status: 503 }));
  expect(await first).toBe(false);
  await vi.advanceTimersByTimeAsync(30_000);
  expect(peers[1]!.closed).toBe(false);
  expect(webrtc.isConnected.value).toBe(true);
  await expect(webrtc.fetch(request)).rejects.toThrow('requested server');
});

test('handshake deadline covers stalled signaling and disconnect cancels retries', async () => {
  offer.mockReturnValueOnce(Promise.withResolvers<Response>().promise);

  const attempt = webrtc.connect(server);

  await vi.advanceTimersByTimeAsync(30_000);
  expect(await attempt).toBe(false);
  expect(peers[0]!.closed).toBe(true);
  webrtc.disconnect();
  await vi.advanceTimersByTimeAsync(10_000);
  expect(offer).toHaveBeenCalledTimes(1);
});

test('return credit as the reader consumes the requested window without a server echo', async () => {
  await webrtc.connect(server);

  const dc = peers[0]!.http;
  const response = webrtc.fetch(request);

  await vi.advanceTimersByTimeAsync(0);

  const { responseWindow } = JSON.parse(String(dc.sent[0])) as { responseWindow: number };

  expect(responseWindow).toBe(1024 * 1024);
  dc.receive(JSON.stringify({ status: 200, headers: [] }));

  const reader = (await response).body.getReader();

  dc.receive(new ArrayBuffer(responseWindow / 2));
  dc.receive(new ArrayBuffer(responseWindow / 2));
  await vi.advanceTimersByTimeAsync(0);
  expect(dc.sent).toHaveLength(1);
  await reader.read();
  await vi.advanceTimersByTimeAsync(0);
  expect(dc.sent[1]).toBe(JSON.stringify({ credit: responseWindow / 2 }));
  await reader.cancel();
  expect(dc.readyState).toBe('closed');
});

test('reject a response that exceeds the unread byte budget', async () => {
  await webrtc.connect(server);

  const dc = peers[0]!.http;
  const response = webrtc.fetch(request);

  await vi.advanceTimersByTimeAsync(0);
  dc.receive(JSON.stringify({ status: 200, headers: [] }));

  const reader = (await response).body.getReader();

  dc.receive(new ArrayBuffer(1024 * 1024));
  dc.receive(new ArrayBuffer(1));
  await expect(reader.read()).rejects.toThrow('exceeded the response window');
  expect(dc.readyState).toBe('closed');
});

test('uploads honor the negotiated message size and resume on buffer drain', async () => {
  await webrtc.connect(server);

  const dc = peers[0]!.http;
  const response = webrtc.fetch({ ...request, method: 'POST', body: new ArrayBuffer(1024 * 1024 + 1) });

  await vi.advanceTimersByTimeAsync(0);
  expect(dc.bufferedAmount).toBe(1024 * 1024);
  expect(dc.sent[1]).toHaveLength(16 * 1024);
  dc.bufferedAmount = 0;
  dc.dispatchEvent(new Event('bufferedamountlow'));
  expect(dc.sent.at(-1)).toBe('{"eof":true}');
  dc.receive(JSON.stringify({ status: 200, headers: [] }));
  dc.receive('{"eof":true}');
  expect((await response).status).toBe(200);
});
