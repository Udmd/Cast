import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { SingleChatUp } from './frames';
import { CometSocket, type CometSocketOptions, type ConnectionState } from './socket';

class FakeSocket {
  static instances: FakeSocket[] = [];
  readyState = 0;
  sent: string[] = [];
  onopen: ((event: Event) => void) | null = null;
  onmessage: ((event: MessageEvent) => void) | null = null;
  onclose: ((event: CloseEvent) => void) | null = null;
  onerror: ((event: Event) => void) | null = null;
  closed = false;

  constructor(readonly url: string) {
    FakeSocket.instances.push(this);
  }

  send(data: string) {
    this.sent.push(data);
  }

  close() {
    this.closed = true;
    this.readyState = 3;
  }

  open() {
    this.readyState = 1;
    this.onopen?.(new Event('open'));
  }

  receive(frame: object) {
    this.onmessage?.({ data: JSON.stringify(frame) } as MessageEvent);
  }

  drop(code = 1006) {
    this.readyState = 3;
    this.onclose?.({ code } as CloseEvent);
  }
}

const last = () => FakeSocket.instances[FakeSocket.instances.length - 1];
const flush = () => vi.advanceTimersByTimeAsync(0);

function setup(overrides: Partial<CometSocketOptions> = {}) {
  const states: ConnectionState[] = [];
  const onUnauthorized = vi.fn();
  const onFrame = vi.fn();
  const socket = new CometSocket({
    url: 'ws://comet/ws',
    token: 'tok en',
    verifyToken: async () => true,
    onState: (state) => states.push(state),
    onUnauthorized,
    onFrame,
    createSocket: (url) => new FakeSocket(url),
    ackTimeoutMs: 1000,
    ...overrides,
  });
  return { socket, states, onUnauthorized, onFrame };
}

const message = (id: string): SingleChatUp => ({
  type: 'single_chat',
  to_user_id: 2,
  client_msg_id: id,
  content: 'hi',
});

beforeEach(() => {
  vi.useFakeTimers();
  FakeSocket.instances = [];
});

afterEach(() => {
  vi.useRealTimers();
});

describe('CometSocket', () => {
  it('connects with the login token and reports state', () => {
    const { socket, states } = setup();
    socket.start();
    expect(last().url).toBe('ws://comet/ws?token=tok%20en');
    last().open();
    expect(socket.isOpen).toBe(true);
    expect(states.map((state) => state.status)).toEqual(['connecting', 'open']);
  });

  it('sends the single-chat frame as-is', () => {
    const { socket } = setup();
    socket.start();
    last().open();
    void socket.sendMessage(message('a'));
    expect(JSON.parse(last().sent[0])).toEqual({
      type: 'single_chat',
      to_user_id: 2,
      client_msg_id: 'a',
      content: 'hi',
    });
  });

  it('resolves a message on its ack and rejects on its error frame', async () => {
    const { socket, onFrame } = setup();
    socket.start();
    last().open();

    const ok = socket.sendMessage(message('a'));
    const bad = socket.sendMessage(message('b'));
    expect(last().sent).toHaveLength(2);
    last().receive({ type: 'ack', client_msg_id: 'a', msg_id: 'single:1:2-9' });
    last().receive({ type: 'error', client_msg_id: 'b', message: 'logic not available' });

    await expect(ok).resolves.toMatchObject({ msgId: 'single:1:2-9' });
    await expect(bad).rejects.toThrow('消息服务暂不可用');
    expect(onFrame).toHaveBeenCalledTimes(2);
  });

  it('rejects when not connected and on ack timeout', async () => {
    const { socket } = setup();
    await expect(socket.sendMessage(message('x'))).rejects.toThrow('未连接');
    socket.start();
    last().open();
    const pending = socket.sendMessage(message('y'));
    const assertion = expect(pending).rejects.toThrow('发送超时');
    await vi.advanceTimersByTimeAsync(1000);
    await assertion;
  });

  it('reconnects with exponential backoff and sends nothing on reopen (no catch-up)', async () => {
    const { socket, states } = setup();
    socket.start();
    last().open();
    const inflight = socket.sendMessage(message('z'));
    const assertion = expect(inflight).rejects.toThrow('连接已断开');

    last().drop();
    await assertion;
    expect(states.at(-1)).toMatchObject({ status: 'reconnecting', attempt: 1 });
    await vi.advanceTimersByTimeAsync(999);
    expect(FakeSocket.instances).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(FakeSocket.instances).toHaveLength(2);

    // 第二次连上前又失败：先复核 token，再按 2s 退避
    last().drop();
    await flush();
    expect(states.at(-1)).toMatchObject({ status: 'reconnecting', attempt: 2 });
    await vi.advanceTimersByTimeAsync(2000);
    expect(FakeSocket.instances).toHaveLength(3);

    last().open();
    expect(last().url).toBe('ws://comet/ws?token=tok%20en');
    expect(last().sent).toEqual([]);
    expect(socket.state).toMatchObject({ status: 'open', attempt: 0 });
  });

  it('rejoins chatroom subscriptions after reconnect', async () => {
    const { socket } = setup();
    socket.start();
    last().open();
    socket.joinRoom(7);
    socket.joinRoom(8);
    expect(last().sent.map((item) => JSON.parse(item))).toEqual([
      { type: 'chatroom_join', room_id: 7 },
      { type: 'chatroom_join', room_id: 8 },
    ]);

    last().sent = [];
    last().drop();
    await vi.advanceTimersByTimeAsync(999);
    await vi.advanceTimersByTimeAsync(1);
    expect(FakeSocket.instances).toHaveLength(2);
    last().open();
    expect(last().sent.map((item) => JSON.parse(item))).toEqual([
      { type: 'chatroom_join', room_id: 7 },
      { type: 'chatroom_join', room_id: 8 },
    ]);
    // 离开的房间不再重订
    socket.leaveRoom(7);
    expect(socket.rooms.has(7)).toBe(false);
  });

  it('tracks rooms added directly to the set and resends on open', () => {
    const { socket } = setup();
    socket.rooms.add(42);
    socket.start();
    last().open();
    expect(last().sent.map((item) => JSON.parse(item))).toEqual([
      { type: 'chatroom_join', room_id: 42 },
    ]);
  });

  it('waits for onConnected before reporting open and buffers frames meanwhile', async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const { socket, states, onFrame } = setup({ onConnected: () => gate });
    socket.start();
    last().open();
    expect(socket.state.status).toBe('connecting');
    last().receive({ type: 'single_chat', from_user_id: 1, to_user_id: 2, msg_id: 'single:1:2-1' });
    expect(onFrame).not.toHaveBeenCalled();
    release();
    await flush();
    expect(socket.state.status).toBe('open');
    expect(onFrame).toHaveBeenCalledTimes(1);
    expect(states.at(-1)?.status).toBe('open');
  });

  it('stops and reports unauthorized when the handshake fails with an invalid token', async () => {
    const { socket, onUnauthorized } = setup({ verifyToken: async () => false });
    socket.start();
    last().drop();
    await flush();
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    expect(socket.state.status).toBe('unauthorized');
    await vi.advanceTimersByTimeAsync(60_000);
    expect(FakeSocket.instances).toHaveLength(1);
  });

  it('verifies the token after a 4001 close and stops when it is invalid', async () => {
    const { socket, onUnauthorized } = setup({ verifyToken: async () => false });
    socket.start();
    last().open();
    last().drop(4001);
    await flush();
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(FakeSocket.instances).toHaveLength(1);
  });

  it('stop() closes the socket without reconnecting', async () => {
    const { socket } = setup();
    socket.start();
    last().open();
    socket.stop();
    expect(last().closed).toBe(true);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(FakeSocket.instances).toHaveLength(1);
    expect(socket.state.status).toBe('stopped');
  });
});
