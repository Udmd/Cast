import { create } from 'zustand';
import { upsertItem, type ChatMessage } from '../realtime/messages';
import type { ConnectionState } from '../realtime/socket';

/** 每个会话最多保留的实时条目数（历史由 react-query 分页管理） */
const LIVE_LIMIT = 500;

interface ChatState {
  /** 本次页面生命周期内收到 / 发出的实时消息，按会话分组 */
  live: Record<string, ChatMessage[]>;
  /** 每个会话本地已知的最大 msg_seq，重连时作为 /api/sync 的入参 */
  cursors: Record<string, number>;
  /** 对方已读回执：每个会话对端已读到的最大 msg_seq */
  peerReadSeq: Record<string, number>;
  /** 对方最近一次 typing 事件时间戳（毫秒） */
  typingAt: Record<string, number>;
  /** uid → 展示名缓存（会话列表 / 用户信息接口填充） */
  names: Record<number, string>;
  connection: ConnectionState;
  /** 正在查看的会话：收到其他会话的消息时弹出提醒 */
  activeSessionId: string | null;
  upsert: (item: ChatMessage) => void;
  patch: (sessionId: string, key: string, patch: Partial<ChatMessage>) => void;
  removeSeq: (sessionId: string, seq: number) => void;
  advanceCursor: (sessionId: string, seq: number) => void;
  setPeerReadSeq: (sessionId: string, seq: number) => void;
  setTyping: (sessionId: string, at: number) => void;
  rememberName: (userId: number, name: string) => void;
  setConnection: (state: ConnectionState) => void;
  setActiveSession: (sessionId: string | null) => void;
  reset: () => void;
}

const initial = {
  live: {},
  cursors: {},
  peerReadSeq: {},
  typingAt: {},
  names: {},
  connection: { status: 'idle', attempt: 0, retryAt: null } as ConnectionState,
  activeSessionId: null,
};

export const useChatStore = create<ChatState>()((set) => ({
  ...initial,
  /** 同 key / 同 (session_id, msg_seq) 合并：本端待确认消息被服务端推送 / ACK 补全 */
  upsert: (item) =>
    set((state) => {
      const nextCursor =
        item.seq !== undefined && item.seq > (state.cursors[item.sessionId] ?? 0)
          ? item.seq
          : state.cursors[item.sessionId];
      const cursors =
        nextCursor !== undefined && nextCursor !== state.cursors[item.sessionId]
          ? { ...state.cursors, [item.sessionId]: nextCursor }
          : state.cursors;
      return {
        live: {
          ...state.live,
          [item.sessionId]: upsertItem(state.live[item.sessionId] ?? [], item, LIVE_LIMIT),
        },
        cursors,
      };
    }),
  patch: (sessionId, key, patch) =>
    set((state) => {
      const list = state.live[sessionId];
      if (!list) return state;
      return {
        live: {
          ...state.live,
          [sessionId]: list.map((entry) => (entry.key === key ? { ...entry, ...patch } : entry)),
        },
      };
    }),
  removeSeq: (sessionId, seq) =>
    set((state) => {
      const list = state.live[sessionId];
      if (!list) return state;
      return {
        live: {
          ...state.live,
          [sessionId]: list.filter((entry) => entry.seq !== seq),
        },
      };
    }),
  advanceCursor: (sessionId, seq) =>
    set((state) => {
      if (!sessionId || seq <= (state.cursors[sessionId] ?? 0)) return state;
      return { cursors: { ...state.cursors, [sessionId]: seq } };
    }),
  setPeerReadSeq: (sessionId, seq) =>
    set((state) => {
      if (!sessionId || seq <= (state.peerReadSeq[sessionId] ?? 0)) return state;
      return { peerReadSeq: { ...state.peerReadSeq, [sessionId]: seq } };
    }),
  setTyping: (sessionId, at) =>
    set((state) => ({ typingAt: { ...state.typingAt, [sessionId]: at } })),
  rememberName: (userId, name) =>
    set((state) => {
      if (userId <= 0 || !name || state.names[userId] === name) return state;
      return { names: { ...state.names, [userId]: name } };
    }),
  setConnection: (connection) => set({ connection }),
  setActiveSession: (activeSessionId) => set({ activeSessionId }),
  reset: () =>
    set({
      ...initial,
      live: {},
      cursors: {},
      peerReadSeq: {},
      typingAt: {},
      names: {},
      connection: { ...initial.connection },
    }),
}));

const EMPTY: ChatMessage[] = [];

export function useLiveItems(sessionId: string) {
  return useChatStore((state) => state.live[sessionId] ?? EMPTY);
}
