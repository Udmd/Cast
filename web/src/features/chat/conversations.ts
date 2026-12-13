import type { SingleSession } from '../../api/types';
import type { ChatMessage } from '../../realtime/messages';

/** 会话里本次收发的最后一条消息 */
export function latestChat(items: ChatMessage[] | undefined): ChatMessage | null {
  return items?.length ? items[items.length - 1] : null;
}

/** 本次有新消息的会话按最新时间置顶，其余保持服务端顺序 */
export function sortConversations(
  sessions: SingleSession[],
  live: Record<string, ChatMessage[]>,
): SingleSession[] {
  const latest = (item: SingleSession) => latestChat(live[item.sessionId])?.time ?? 0;
  return sessions
    .map((item, index) => ({ item, index, time: latest(item) }))
    .sort((a, b) => b.time - a.time || a.index - b.index)
    .map(({ item }) => item);
}
