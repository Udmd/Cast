import { translateServerMessage } from '../api/errors';
import { parseFrame, type AckFrame, type DownFrame, type TypingUp, type UpstreamFrame } from './frames';

export type ConnectionStatus =
  'idle' | 'connecting' | 'open' | 'reconnecting' | 'unauthorized' | 'stopped';

export interface ConnectionState {
  status: ConnectionStatus;
  /** 连续失败次数（成功建连后清零） */
  attempt: number;
  /** 下次重连的时间戳（毫秒） */
  retryAt: number | null;
}

type WebSocketLike = Pick<WebSocket, 'readyState' | 'send' | 'close'> & {
  onopen: ((event: Event) => void) | null;
  onmessage: ((event: MessageEvent) => void) | null;
  onclose: ((event: CloseEvent) => void) | null;
  onerror: ((event: Event) => void) | null;
};

export type WebSocketFactory = (url: string) => WebSocketLike;

export interface CometSocketOptions {
  url: string;
  /** 登录 token，直接作为 ?token= 握手 */
  token: string;
  /** 握手失败或 4001 关闭后用 HTTP 复核 token；返回 false 表示已失效 */
  verifyToken: (token: string) => Promise<boolean>;
  /**
   * WS 打开后的就绪门槛（Web 端用来先调 /api/sync 补拉）。返回的 Promise resolve 前
   * 不对外报告 open、不处理下行帧、不接受发送；期间到达的帧先缓存，resolve 后按序分发。
   */
  onConnected?: () => Promise<void> | void;
  onFrame?: (frame: DownFrame) => void;
  onState?: (state: ConnectionState) => void;
  onUnauthorized?: () => void;
  createSocket?: WebSocketFactory;
  ackTimeoutMs?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
}

export class SocketError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SocketError';
  }
}

interface PendingAck {
  resolve: (ack: AckFrame) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

const OPEN = 1;
/** Comet 握手后 token 校验失败的关闭码 */
const CLOSE_UNAUTHORIZED = 4001;

/**
 * Comet WebSocket 客户端（与 UI 无关）：
 * - 用登录 token 直接握手（?token=）；
 * - 消息按 client_msg_id 关联 ACK / error，超时拒绝；
 * - 掉线指数退避重连（1s 起，最长 16s）。基础版重连后不补拉断线期间的消息（v0.2 再做）；
 * - 从未建连成功或收到 4001 时先用 HTTP 复核 token，失效则停止并回调 onUnauthorized。
 */
export class CometSocket {
  /** 当前已进入的聊天室集合；断线重连 onopen 后自动逐个重发 chatroom_join */
  readonly rooms = new Set<number>();
  private readonly options: Required<
    Pick<CometSocketOptions, 'ackTimeoutMs' | 'baseDelayMs' | 'maxDelayMs' | 'createSocket'>
  > &
    CometSocketOptions;
  private ws: WebSocketLike | null = null;
  private generation = 0;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private running = false;
  private ready = true;
  private pendingFrames: string[] = [];
  private readonly pending = new Map<string, PendingAck>();
  private current: ConnectionState = { status: 'idle', attempt: 0, retryAt: null };

  constructor(options: CometSocketOptions) {
    this.options = {
      ackTimeoutMs: 10_000,
      baseDelayMs: 1_000,
      maxDelayMs: 16_000,
      createSocket: (url) => new WebSocket(url),
      ...options,
    };
  }

  get state() {
    return this.current;
  }

  get isOpen() {
    return this.ws?.readyState === OPEN && this.current.status === 'open';
  }

  start() {
    if (this.running) return;
    this.running = true;
    this.connect();
  }

  stop() {
    this.running = false;
    this.teardown('连接已关闭');
    this.setState({ status: 'stopped', attempt: 0, retryAt: null });
  }

  /** 跳过等待立即重连 */
  reconnectNow() {
    if (!this.running || this.current.status === 'open') return;
    this.connect();
  }

  /** 发送易失信号（正在输入），不等 ACK、不占序号 */
  sendTyping(frame: TypingUp): void {
    const ws = this.ws;
    if (!ws || !this.isOpen) return;
    ws.send(JSON.stringify(frame));
  }

  /** 进入聊天室：记录到 rooms，连接已打开时立即发送 chatroom_join */
  joinRoom(roomId: number): void {
    if (!Number.isFinite(roomId) || roomId <= 0) return;
    this.rooms.add(roomId);
    this.sendChatroomJoin(roomId);
  }

  /** 离开聊天室：从 rooms 移除；连接已打开时通知服务端 */
  leaveRoom(roomId: number): void {
    this.rooms.delete(roomId);
    const ws = this.ws;
    if (!ws || !this.isOpen) return;
    ws.send(JSON.stringify({ type: 'chatroom_leave', room_id: roomId }));
  }

  /** 发送上行帧（单聊 / 撤回 / 删除 / chatroom_join），ACK 时 resolve；error/超时 reject */
  sendMessage(frame: UpstreamFrame): Promise<AckFrame> {
    const ws = this.ws;
    if (!ws || !this.isOpen) {
      return Promise.reject(new SocketError('未连接到消息服务器，请稍候重试'));
    }
    if (frame.type === 'chatroom_join' && frame.room_id > 0) {
      this.rooms.add(frame.room_id);
    }
    const id = frame.client_msg_id;
    if (!id) {
      // 无 client_msg_id 的帧（如 chatroom_join）不等 ACK，直接发送。
      ws.send(JSON.stringify(frame));
      return Promise.resolve({ type: 'ack' });
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new SocketError('发送超时，请重试'));
      }, this.options.ackTimeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      ws.send(JSON.stringify(frame));
    });
  }

  private sendChatroomJoin(roomId: number) {
    const ws = this.ws;
    if (!ws || !this.isOpen) return;
    ws.send(JSON.stringify({ type: 'chatroom_join', room_id: roomId }));
  }

  private rejoinRooms() {
    for (const roomId of this.rooms) this.sendChatroomJoin(roomId);
  }

  private setState(next: ConnectionState) {
    this.current = next;
    this.options.onState?.(next);
  }

  private teardown(reason: string) {
    this.generation += 1;
    this.ready = true;
    this.pendingFrames = [];
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = null;
    if (this.ws) {
      const socket = this.ws;
      this.ws = null;
      // 先摘掉回调，避免旧连接的 close 事件触发重连
      socket.onopen = socket.onmessage = socket.onclose = socket.onerror = null;
      socket.close();
    }
    this.failPending(reason);
  }

  private failPending(reason: string) {
    for (const [id, entry] of this.pending) {
      clearTimeout(entry.timer);
      entry.reject(new SocketError(reason));
      this.pending.delete(id);
    }
  }

  private connect() {
    this.teardown('连接已重置');
    const generation = this.generation;
    const { attempt } = this.current;
    this.setState({ status: attempt > 0 ? 'reconnecting' : 'connecting', attempt, retryAt: null });

    const { url, token } = this.options;
    let socket: WebSocketLike;
    try {
      socket = this.options.createSocket(
        `${url}${url.includes('?') ? '&' : '?'}token=${encodeURIComponent(token)}`,
      );
    } catch {
      this.scheduleRetry();
      return;
    }
    this.ws = socket;
    let opened = false;

    socket.onopen = () => {
      if (generation !== this.generation) return;
      opened = true;
      const hook = this.options.onConnected;
      if (!hook) {
        this.ready = true;
        this.setState({ status: 'open', attempt: 0, retryAt: null });
        this.rejoinRooms();
        return;
      }
      // 同步（首次/重连补拉）完成前不报告 open，下行帧先缓存。
      this.ready = false;
      let gate: Promise<void>;
      try {
        gate = Promise.resolve(hook());
      } catch (error) {
        gate = Promise.reject(error);
      }
      void gate.then(
        () => {
          if (generation !== this.generation || this.ws !== socket) return;
          this.ready = true;
          this.setState({ status: 'open', attempt: 0, retryAt: null });
          this.rejoinRooms();
          const frames = this.pendingFrames;
          this.pendingFrames = [];
          for (const data of frames) this.handleMessage(data);
        },
        () => {
          if (generation !== this.generation || this.ws !== socket) return;
          this.teardown('同步失败');
          if (this.running) this.scheduleRetry();
        },
      );
    };
    socket.onmessage = (event) => {
      if (generation !== this.generation) return;
      const data = String(event.data);
      if (!this.ready) {
        this.pendingFrames.push(data);
        return;
      }
      this.handleMessage(data);
    };
    socket.onerror = () => undefined;
    socket.onclose = (event) => {
      if (generation !== this.generation) return;
      this.ws = null;
      this.ready = true;
      this.pendingFrames = [];
      this.failPending('连接已断开，请重试');
      if (!this.running) return;
      if (!opened || event.code === CLOSE_UNAUTHORIZED) {
        void this.verifyThenRetry(generation);
      } else {
        this.scheduleRetry();
      }
    };
  }

  private async verifyThenRetry(generation: number) {
    let valid = true;
    try {
      valid = await this.options.verifyToken(this.options.token);
    } catch {
      // 复核本身失败（网络问题）时按"仍有效"处理，继续重连
    }
    if (generation !== this.generation || !this.running) return;
    if (valid) this.scheduleRetry();
    else this.unauthorized();
  }

  private scheduleRetry() {
    const attempt = this.current.attempt + 1;
    const delay = Math.min(this.options.baseDelayMs * 2 ** (attempt - 1), this.options.maxDelayMs);
    this.setState({ status: 'reconnecting', attempt, retryAt: Date.now() + delay });
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      this.connect();
    }, delay);
  }

  private unauthorized() {
    this.running = false;
    this.teardown('登录已失效');
    this.setState({ status: 'unauthorized', attempt: 0, retryAt: null });
    this.options.onUnauthorized?.();
  }

  private handleMessage(data: string) {
    const frame = parseFrame(data);
    if ((frame.type === 'ack' || frame.type === 'error') && frame.clientMsgId) {
      const entry = this.pending.get(frame.clientMsgId);
      if (entry) {
        clearTimeout(entry.timer);
        this.pending.delete(frame.clientMsgId);
        if (frame.type === 'ack') entry.resolve(frame);
        else entry.reject(new SocketError(translateServerMessage(frame.message)));
      }
    }
    this.options.onFrame?.(frame);
  }
}
