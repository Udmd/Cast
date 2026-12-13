import { create } from 'zustand';
import { upsertItem, type ChatMessage } from '../realtime/messages';
import type { ConnectionState } from '../realtime/socket';

/** 每个会话最多保留的实时条目数（历史由 react-query 分页管理） */
const LIVE_LIMIT = 500;

interface ChatState {
  /** 本次页面生命周期内收到 / 发出的实时消息，按会话分组 */
  live: Record<string, ChatMessage[]>;
  connection: ConnectionState;
  /** 正在查看的会话：收到其他会话的消息时弹出提醒 */
  activeSessionId: string | null;
  upsert: (item: ChatMessage) => void;
  patch: (sessionId: string, key: string, patch: Partial<ChatMessage>) => void;
  setConnection: (state: ConnectionState) => void;
  setActiveSession: (sessionId: string | null) => void;
  reset: () => void;
}

const initial = {
  live: {},
  connection: { status: 'idle', attempt: 0, retryAt: null } as ConnectionState,
  activeSessionId: null,
};

export const useChatStore = create<ChatState>()((set) => ({
  ...initial,
  /** 同 key 合并：本端待确认消息被服务端推送 / ACK 补全 msg_id 与序号 */
  upsert: (item) =>
    set((state) => ({
      live: {
        ...state.live,
        [item.sessionId]: upsertItem(state.live[item.sessionId] ?? [], item, LIVE_LIMIT),
      },
    })),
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
  setConnection: (connection) => set({ connection }),
  setActiveSession: (activeSessionId) => set({ activeSessionId }),
  reset: () => set(initial),
}));

const EMPTY: ChatMessage[] = [];

export function useLiveItems(sessionId: string) {
  return useChatStore((state) => state.live[sessionId] ?? EMPTY);
}
