import { extractText, messageKey, singleSessionId, splitMsgId, type ChatMessage } from './messages';

/* ---------- 上行帧 ---------- */

/** 单聊消息上行帧 */
export interface SingleChatUp {
  type: 'single_chat';
  to_user_id: number;
  client_msg_id: string;
  content: string;
}

/** 群聊消息上行帧 */
export interface GroupChatUp {
  type: 'group_chat';
  group_id: number;
  client_msg_id: string;
  content: string;
}

/** 撤回上行帧：session_id + 被撤回的 msg_seq */
export interface RecallUp {
  type: 'recall';
  session_id: string;
  msg_seq: number;
  client_msg_id: string;
}

/** 仅自己删除上行帧：不占序号 */
export interface DeleteUp {
  type: 'delete';
  session_id: string;
  msg_seq: number;
  client_msg_id: string;
}

/** 聊天室加入上行帧：首次进入/断线重连后都要重新订阅房间 */
export interface ChatroomJoinUp {
  type: 'chatroom_join';
  room_id: number;
  client_msg_id?: string;
}

/** 正在输入上行帧：不占序号、不落盘、无需 ACK */
export interface TypingUp {
  type: 'typing';
  session_id: string;
}

export type UpstreamFrame = SingleChatUp | GroupChatUp | RecallUp | DeleteUp | ChatroomJoinUp;

/* ---------- 下行帧 ---------- */

export interface AckFrame {
  type: 'ack';
  clientMsgId?: string;
  msgId?: string;
}

export interface ErrorFrame {
  type: 'error';
  clientMsgId?: string;
  message: string;
  /** 业务错误码（撤回失败 3001/3002/3003/3004 等） */
  code?: number;
}

/** 单聊推送：上行原文 + Logic 注入的 msg_id、msg_seq、create_time、from_user_id */
export interface PushFrame {
  type: 'single_chat' | 'group_chat';
  sessionId: string;
  msgId?: string;
  seq?: number;
  clientMsgId?: string;
  fromUserId: number;
  toUserId?: number;
  time: number;
  text: string;
  /** 发送方自己的其它连接收到的回显帧带 from_self=true */
  fromSelf?: boolean;
}

/** 撤回控制消息实时帧 */
export interface RecallFrame {
  type: 'recall';
  sessionId: string;
  msgId?: string;
  /** 撤回控制消息自己的序号（新分配的序号） */
  seq?: number;
  /** 被撤回的原消息序号 */
  recallMsgSeq?: number;
  fromUserId: number;
  fromSelf?: boolean;
  time: number;
}

/** 群系统消息（成员退出等）：居中的时间线提示，不计未读 */
export interface GroupSystemFrame {
  type: 'group_system';
  sessionId: string;
  groupId?: number;
  event?: string;
  userId?: number;
  userName?: string;
  msgId?: string;
  seq?: number;
  time: number;
  text: string;
}

/** 单聊已读回执：对端已读到 read_seq */
export interface ReadReceiptFrame {
  type: 'read_receipt';
  sessionId: string;
  reader?: number;
  readSeq?: number;
}

/** 对方正在输入（易失事件） */
export interface TypingFrame {
  type: 'typing';
  sessionId: string;
  fromUserId: number;
  toUserId?: number;
}

/** 本人其它端已读游标变化 */
export interface ReadSyncFrame {
  type: 'read_sync';
  sessionId: string;
  readSeq?: number;
  unread?: number;
}

export interface UnknownFrame {
  type: 'unknown';
  raw: string;
}

export type DownFrame =
  | AckFrame
  | ErrorFrame
  | PushFrame
  | RecallFrame
  | GroupSystemFrame
  | ReadReceiptFrame
  | TypingFrame
  | ReadSyncFrame
  | UnknownFrame;

/** 推送 → 时间线消息（与本端待确认消息同 key，收到回推即完成合并） */
export function messageFromPush(frame: PushFrame): ChatMessage {
  return {
    key: messageKey(frame.fromUserId, frame.clientMsgId, frame.msgId),
    sessionId: frame.sessionId,
    msgId: frame.msgId,
    seq: frame.seq,
    clientMsgId: frame.clientMsgId,
    senderId: frame.fromUserId,
    text: frame.text,
    time: frame.time,
    status: 'sent',
    ...(frame.fromSelf ? { fromSelf: true } : {}),
  };
}

function str(value: unknown) {
  return typeof value === 'string' && value !== '' ? value : undefined;
}

function num(value: unknown) {
  const parsed = typeof value === 'string' ? Number(value) : value;
  return typeof parsed === 'number' && Number.isFinite(parsed) && parsed !== 0 ? parsed : undefined;
}

function nonNegative(value: unknown) {
  const parsed = typeof value === 'string' ? Number(value) : value;
  return typeof parsed === 'number' && Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

export function parseFrame(raw: string): DownFrame {
  let data: Record<string, unknown>;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== 'object' || parsed === null) return { type: 'unknown', raw };
    data = parsed as Record<string, unknown>;
  } catch {
    return { type: 'unknown', raw };
  }

  switch (data.type) {
    case 'ack':
      return { type: 'ack', clientMsgId: str(data.client_msg_id), msgId: str(data.msg_id) };
    case 'error': {
      const code = nonNegative(data.code);
      return {
        type: 'error',
        clientMsgId: str(data.client_msg_id),
        message: str(data.message) ?? 'error',
        ...(code !== undefined ? { code } : {}),
      };
    }
    case 'recall':
      return parseRecall(data, raw);
    case 'group_system':
      return parseGroupSystem(data, raw);
    case 'read_receipt': {
      const sessionId = str(data.session_id);
      if (!sessionId) return { type: 'unknown', raw };
      return {
        type: 'read_receipt',
        sessionId,
        reader: num(data.reader) ?? num(data.reader_id),
        readSeq: nonNegative(data.read_seq),
      };
    }
    case 'typing': {
      const sessionId = str(data.session_id);
      const fromUserId = num(data.from_user_id) ?? num(data.sender_id) ?? 0;
      if (!sessionId) return { type: 'unknown', raw };
      return {
        type: 'typing',
        sessionId,
        fromUserId,
        toUserId: num(data.to_user_id),
      };
    }
    case 'single_chat':
    case 'group_chat':
      return parsePush(data, raw);
    case 'read_sync': {
      const sessionId = str(data.session_id);
      if (!sessionId) return { type: 'unknown', raw };
      return {
        type: 'read_sync',
        sessionId,
        readSeq: nonNegative(data.read_seq),
        unread: nonNegative(data.unread),
      };
    }
    default:
      return { type: 'unknown', raw };
  }
}

function parsePush(data: Record<string, unknown>, raw: string): DownFrame {
  const msgId = str(data.msg_id);
  const fromUserId = num(data.from_user_id) ?? num(data.sender_id) ?? 0;
  const toUserId = num(data.to_user_id);
  const fromMsgId = splitMsgId(msgId);

  let sessionId = str(data.session_id) ?? fromMsgId?.sessionId;
  if (!sessionId && fromUserId && toUserId) sessionId = singleSessionId(fromUserId, toUserId);
  if (!sessionId) return { type: 'unknown', raw };

  return {
    type: data.type === 'group_chat' ? 'group_chat' : 'single_chat',
    sessionId,
    msgId,
    seq: num(data.msg_seq) ?? fromMsgId?.seq,
    clientMsgId: str(data.client_msg_id),
    fromUserId,
    toUserId,
    time: num(data.create_time) ?? num(data.timestamp_ms) ?? Date.now(),
    text: extractText(data.content),
    ...(data.from_self === true ? { fromSelf: true } : {}),
  };
}

function parseGroupSystem(
  data: Record<string, unknown>,
  raw: string,
): GroupSystemFrame | { type: 'unknown'; raw: string } {
  const msgId = str(data.msg_id);
  const fromMsgId = splitMsgId(msgId);
  const sessionId = str(data.session_id) ?? fromMsgId?.sessionId;
  if (!sessionId) return { type: 'unknown', raw };
  let groupId = num(data.group_id);
  if (groupId === undefined && sessionId.startsWith('group:')) {
    const parsed = Number(sessionId.slice('group:'.length));
    if (Number.isFinite(parsed) && parsed > 0) groupId = parsed;
  }
  const userName = str(data.user_name);
  const text =
    str(data.text) ?? (userName ? `${userName} 退出了群聊` : '群聊成员已退出');
  return {
    type: 'group_system',
    sessionId,
    groupId,
    event: str(data.event),
    userId: num(data.user_id),
    userName,
    msgId,
    seq: num(data.msg_seq) ?? fromMsgId?.seq,
    time: num(data.create_time) ?? num(data.timestamp_ms) ?? Date.now(),
    text,
  };
}

function recallTargetOf(data: Record<string, unknown>) {
  const direct =
    nonNegative(data.recall_msg_seq) ??
    nonNegative(data.target_msg_seq) ??
    nonNegative(data.recalled_msg_seq) ??
    nonNegative(data.ref_msg_seq) ??
    nonNegative(data.msg_seq);
  if (direct !== undefined) return direct;
  const inner = parseMaybeObject(data.content);
  if (!inner) return undefined;
  return (
    nonNegative(inner.recall_msg_seq) ??
    nonNegative(inner.target_msg_seq) ??
    nonNegative(inner.recalled_msg_seq) ??
    nonNegative(inner.msg_seq)
  );
}

function parseMaybeObject(value: unknown): Record<string, unknown> | undefined {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  if (typeof value !== 'string') return undefined;
  try {
    const parsed: unknown = JSON.parse(value);
    return typeof parsed === 'object' && parsed !== null
      ? (parsed as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function parseRecall(data: Record<string, unknown>, raw: string): DownFrame {
  const msgId = str(data.msg_id);
  const fromMsgId = splitMsgId(msgId);
  let sessionId = str(data.session_id) ?? fromMsgId?.sessionId;
  const fromUserId = num(data.from_user_id) ?? num(data.sender_id) ?? 0;
  const toUserId = num(data.to_user_id);
  if (!sessionId && fromUserId && toUserId) sessionId = singleSessionId(fromUserId, toUserId);
  const recallMsgSeq = recallTargetOf(data);
  if (!sessionId || recallMsgSeq === undefined) return { type: 'unknown', raw };
  return {
    type: 'recall',
    sessionId,
    msgId,
    seq: nonNegative(data.new_msg_seq) ?? nonNegative(data.control_msg_seq) ?? fromMsgId?.seq,
    recallMsgSeq,
    fromUserId,
    time: num(data.create_time) ?? num(data.timestamp_ms) ?? Date.now(),
    ...(data.from_self === true ? { fromSelf: true } : {}),
  };
}
