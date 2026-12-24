import { create } from 'zustand';
import { upsertItem, type ChatMessage } from '../realtime/messages';
import type { ConnectionState } from '../realtime/socket';

/** 每个会话最多保留的实时条目数（历史由 react-query 分页管理） */
const LIVE_LIMIT = 500;
const HIDDEN_SESSIONS_KEY = 'zvcast.hiddenSessions.v1';

function loadHiddenSessions(): Record<string, number> {
  try {
    if (typeof localStorage === 'undefined') return {};
    const raw = localStorage.getItem(HIDDEN_SESSIONS_KEY);
    if (!raw) return {};
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return {};
    const out: Record<string, number> = {};
    for (const [key, value] of Object.entries(parsed)) {
      const seq = Number(value);
      if (key && Number.isFinite(seq) && seq >= 0) out[key] = seq;
    }
    return out;
  } catch {
    return {};
  }
}

function saveHiddenSessions(map: Record<string, number>) {
  try {
    if (typeof localStorage === 'undefined') return;
    localStorage.setItem(HIDDEN_SESSIONS_KEY, JSON.stringify(map));
  } catch {
    // 本地存储不可用时忽略（只影响刷新后的保留）
  }
}

export interface ArchivedGroup {
  groupId: number;
  name: string;
  lastSeq: number;
  leftAt: number;
}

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
  /** 已退出群聊：保留本地聊天记录，仅禁止发送/接收 */
  leftGroups: Record<number, ArchivedGroup>;
  /** 已删除的本地会话：sessionId → 删除时的最大 seq（新消息到来后重新出现） */
  hiddenSessions: Record<string, number>;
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
  archiveGroup: (groupId: number, name: string, lastSeq: number) => void;
  clearArchivedGroup: (groupId: number) => void;
  /** 清除某会话的本地消息缓存（live / 游标 / 已读 / 归档群标记） */
  clearLocalConversation: (sessionId: string) => void;
  hideSession: (sessionId: string, hiddenSeq: number) => void;
  clearHiddenSession: (sessionId: string) => void;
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
  leftGroups: {},
  hiddenSessions: loadHiddenSessions(),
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
      let hiddenSessions = state.hiddenSessions;
      const hiddenSeq = hiddenSessions[item.sessionId];
      if (
        hiddenSeq !== undefined &&
        (item.seq === undefined || item.seq > hiddenSeq)
      ) {
        hiddenSessions = { ...hiddenSessions };
        delete hiddenSessions[item.sessionId];
        saveHiddenSessions(hiddenSessions);
      }
      return {
        live: {
          ...state.live,
          [item.sessionId]: upsertItem(state.live[item.sessionId] ?? [], item, LIVE_LIMIT),
        },
        cursors,
        hiddenSessions,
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
  archiveGroup: (groupId, name, lastSeq) =>
    set((state) => ({
      leftGroups: {
        ...state.leftGroups,
        [groupId]: {
          groupId,
          name: name || `群聊 ${groupId}`,
          lastSeq,
          leftAt: Date.now(),
        },
      },
    })),
  clearArchivedGroup: (groupId) =>
    set((state) => {
      if (!(groupId in state.leftGroups)) return state;
      const next = { ...state.leftGroups };
      delete next[groupId];
      return { leftGroups: next };
    }),
  clearLocalConversation: (sessionId) =>
    set((state) => {
      const live = { ...state.live };
      delete live[sessionId];
      const cursors = { ...state.cursors };
      delete cursors[sessionId];
      const peerReadSeq = { ...state.peerReadSeq };
      delete peerReadSeq[sessionId];
      const typingAt = { ...state.typingAt };
      delete typingAt[sessionId];
      let leftGroups = state.leftGroups;
      if (sessionId.startsWith('group:')) {
        const gid = Number(sessionId.slice('group:'.length));
        if (gid > 0 && gid in leftGroups) {
          leftGroups = { ...leftGroups };
          delete leftGroups[gid];
        }
      }
      return { live, cursors, peerReadSeq, typingAt, leftGroups };
    }),
  hideSession: (sessionId, hiddenSeq) =>
    set((state) => {
      const hiddenSessions = {
        ...state.hiddenSessions,
        [sessionId]: Math.max(0, hiddenSeq),
      };
      saveHiddenSessions(hiddenSessions);
      return { hiddenSessions };
    }),
  clearHiddenSession: (sessionId) =>
    set((state) => {
      if (!(sessionId in state.hiddenSessions)) return state;
      const hiddenSessions = { ...state.hiddenSessions };
      delete hiddenSessions[sessionId];
      saveHiddenSessions(hiddenSessions);
      return { hiddenSessions };
    }),
  setConnection: (connection) => set({ connection }),
  setActiveSession: (activeSessionId) => set({ activeSessionId }),
  reset: () => {
    saveHiddenSessions({});
    set({
      ...initial,
      live: {},
      cursors: {},
      peerReadSeq: {},
      typingAt: {},
      names: {},
      leftGroups: {},
      hiddenSessions: {},
      connection: { ...initial.connection },
    });
  },
}));

const EMPTY: ChatMessage[] = [];

export function useLiveItems(sessionId: string) {
  return useChatStore((state) => state.live[sessionId] ?? EMPTY);
}
