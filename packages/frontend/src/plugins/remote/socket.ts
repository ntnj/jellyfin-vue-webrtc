import { useWebSocket } from '@vueuse/core';
import { destr } from 'destr';
import { computed, ref, watch } from 'vue';
import { AUTHORIZATION_PARAMETER } from '@jellyfin/sdk/lib/constants';
import { isNil, sealed } from '@jellyfin-vue/shared/validation';
import auth from './auth.ts';
import sdk from './sdk/index.ts';
import webrtc, { type WebRtcWebSocketHandle } from './webrtc/index.ts';

interface WebSocketMessage {
  MessageType: string;
  Data?: unknown;
}

@sealed
class RemotePluginSocket {
  private _webrtcWsHandle: WebRtcWebSocketHandle | undefined;
  private _reconnectTimer: ReturnType<typeof setTimeout> | undefined;

  private readonly _webrtcWsData = ref<string | undefined>();
  private readonly _webrtcWsConnected = ref(false);

  /**
   * == STATE ==
   */
  private readonly _useWebRtc = computed(() => Boolean(auth.currentServer.value?.SupportsWebRTC));

  private readonly _rawSocketUrl = computed(() => {
    if (!(auth.currentUserToken.value
      && auth.currentServer.value
      && sdk.deviceInfo.id
      && sdk.api?.basePath)) {
      return;
    }

    const socketParameters = new URLSearchParams({
      [AUTHORIZATION_PARAMETER]: auth.currentUserToken.value,
      deviceId: sdk.deviceInfo.id
    }).toString();

    return `${sdk.api.basePath}/socket?${socketParameters}`
      .replace('https:', 'wss:')
      .replace('http:', 'ws:');
  });

  private readonly _httpSocketUrl = computed(() =>
    this._useWebRtc.value ? undefined : this._rawSocketUrl.value
  );

  private readonly _wsPathAndQuery = computed(() => {
    if (!this._rawSocketUrl.value || !sdk.api?.basePath
      || webrtc.activeServerUrl.value !== auth.currentServer.value?.PublicAddress) {
      return;
    }

    try {
      if (new URL(sdk.api.basePath).origin !== webrtc.activeServerOrigin.value) {
        return;
      }

      const parsed = new URL(this._rawSocketUrl.value);

      return `${parsed.pathname}${parsed.search}`;
    } catch {
      return;
    }
  });

  private readonly _keepAliveMessage = 'KeepAlive';
  private readonly _forceKeepAliveMessage = 'ForceKeepAlive';
  private readonly _updateInterval = '0,1';

  private readonly _sendInitialSubscriptions = (): void => {
    this.sendToSocket('ScheduledTasksInfoStart', this._updateInterval);
    this.sendToSocket('ActivityLogEntryStart', this._updateInterval);
    this.sendToSocket('SessionsStart', this._updateInterval);
  };

  /**
   * Formats the message to be sent to the socket
   */
  private readonly _webSocket = useWebSocket(this._httpSocketUrl, {
    autoReconnect: true,
    onConnected: () => {
      this._sendInitialSubscriptions();
    }
  });

  private readonly _rawData = computed(() =>
    (this._useWebRtc.value ? this._webrtcWsData : this._webSocket.data).value
  );

  private readonly _parsedmsg = computed<WebSocketMessage | undefined>(() => destr(this._rawData.value));

  private readonly _closeWebRtcSocket = (): void => {
    if (this._reconnectTimer !== undefined) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = undefined;
    }

    if (this._webrtcWsHandle) {
      this._webrtcWsHandle.close();
      this._webrtcWsHandle = undefined;
    }

    this._webrtcWsConnected.value = false;
  };

  private readonly _openWebRtcSocket = (): void => {
    this._closeWebRtcSocket();

    const path = this._wsPathAndQuery.value;

    if (!this._useWebRtc.value || !webrtc.isConnected.value || !path) {
      return;
    }

    this._webrtcWsHandle = webrtc.openWebSocket(path, {
      onOpen: () => {
        this._webrtcWsConnected.value = true;
        this._sendInitialSubscriptions();
      },
      onMessage: (data) => {
        this._webrtcWsData.value = data;
      },
      onClose: () => {
        this._webrtcWsConnected.value = false;
        this._webrtcWsHandle = undefined;

        if (this._useWebRtc.value && webrtc.isConnected.value && this._wsPathAndQuery.value) {
          this._reconnectTimer = setTimeout(() => {
            this._openWebRtcSocket();
          }, 2000);
        }
      },
      onError: (err) => {
        console.warn('[WebRTC] WebSocket channel error:', err);
      }
    });
  };

  private readonly _formatSocketMessage = (
    name: string,
    data?: WebSocketMessage['Data']
  ): string => {
    const message: WebSocketMessage = { MessageType: name };

    if (!isNil(data)) {
      message.Data = data;
    }

    return JSON.stringify(message);
  };

  public readonly message = computed<WebSocketMessage | undefined>((previous) => {
    if (this._parsedmsg.value?.MessageType === this._keepAliveMessage
      || this._parsedmsg.value?.MessageType === this._forceKeepAliveMessage) {
      return previous;
    }

    return this._parsedmsg.value;
  });

  public readonly isConnected = computed(() =>
    this._useWebRtc.value
      ? this._webrtcWsConnected.value
      : this._webSocket.status.value === 'OPEN'
  );

  /**
   * Send message to socket
   * @param name - Name of the message type to be sent
   * @param data - Payload to send
   */
  public readonly sendToSocket = (
    ...arguments_: Parameters<typeof this._formatSocketMessage>
  ): void => {
    const formatted = this._formatSocketMessage(...arguments_);

    if (this._useWebRtc.value) {
      this._webrtcWsHandle?.send(formatted);
    } else {
      this._webSocket.send(formatted);
    }
  };

  public constructor() {
    watch(
      [this._useWebRtc, webrtc.isConnected, this._wsPathAndQuery],
      () => {
        if (this._useWebRtc.value && webrtc.isConnected.value && this._wsPathAndQuery.value) {
          this._openWebRtcSocket();
        } else {
          this._closeWebRtcSocket();
        }
      },
      { immediate: true }
    );

    /**
     * Sending updates through this watcher to avoid sending KeepAlive messages to consumers of
     * of this plugin
     */
    watch(this._parsedmsg, () => {
      if (this._parsedmsg.value?.MessageType === this._forceKeepAliveMessage) {
        this.sendToSocket(this._keepAliveMessage);
      }
    }, { flush: 'sync' });
  }
}

const RemotePluginSocketInstance = new RemotePluginSocket();
export default RemotePluginSocketInstance;
