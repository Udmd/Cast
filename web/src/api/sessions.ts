import { post, type AuthOption } from './client';
import type {
  RawHistoryMessage,
  RawSingleSession,
  RawSyncResponse,
  RawSyncSession,
  SingleSession,
} from './types';

export async function listSingleSessions(auth?: AuthOption): Promise<SingleSession[]> {
  const raw = await post<{ sessions?: RawSingleSession[] }>('/api/session/list_single', {}, auth);
  return (raw.sessions ?? []).map((item) => {
    const peerId = Number(item.peer_user_id);
    const rawType = item.session_type || item.type || 'single';
    const isGroup = rawType === 'group' || item.session_id.startsWith('group:');
    const groupId = Number(item.group_id) || Number(item.session_id.split(':')[1]) || 0;
    const fallbackName = isGroup ? `群聊 ${groupId}` : `用户 ${peerId}`;
    return {
      sessionId: item.session_id,
      sessionType: isGroup ? ('group' as const) : ('single' as const),
      peerId,
      peerName: item.peer_name || item.group_name || fallbackName,
      groupId: isGroup ? groupId : undefined,
      lastSeq: Number(item.last_msg_seq) || 0,
    };
  });
}

/** 查询用户公开信息（用于没有会话记录时显示对方名字） */
export async function fetchUserInfo(userId: number, auth?: AuthOption) {
  const raw = await post<{ user_id: number; name: string }>(
    '/api/user/info',
    { user_id: userId },
    auth,
  );
  return { userId: Number(raw.user_id), name: raw.name || `用户 ${userId}` };
}

/** anchor_seq = 0 取最新一页；否则取 msg_seq 小于 anchor 的一页 */
export async function fetchHistory(sessionId: string, anchorSeq: number, limit: number) {
  const raw = await post<{ messages?: RawHistoryMessage[] }>('/api/session/history', {
    session_id: sessionId,
    anchor_seq: anchorSeq,
    limit,
  });
  return raw.messages ?? [];
}

export async function fetchUnread(sessionId: string) {
  const raw = await post<{ unread?: number }>('/api/session/unread', { session_id: sessionId });
  return Number(raw.unread) || 0;
}

export async function markRead(sessionId: string, readSeq: number) {
  await post<unknown>('/api/session/mark_read', { session_id: sessionId, read_seq: readSeq });
}

/** 仅自己删除（不占序号，不影响对方）；WS 也可发送 delete 帧 */
export async function deleteMessage(sessionId: string, msgSeq: number) {
  await post<unknown>('/api/session/message_delete', { session_id: sessionId, msg_seq: msgSeq });
}

/** 增量同步：cursors = {session_id: 本地已读到的最大 msg_seq}，空对象表示首次 */
export async function syncSessions(
  cursors: Record<string, number>,
  auth?: AuthOption,
): Promise<RawSyncSession[]> {
  const raw = await post<RawSyncResponse>('/api/sync', cursors, auth);
  return raw.sessions ?? [];
}
