import { extractText, messageKey, singleSessionId, splitMsgId, type ChatMessage } from './messages';

/* ---------- 上行帧 ---------- */

/** 基础版唯一的上行帧：单聊消息 */
export interface SingleChatUp {
  type: 'single_chat';
  to_user_id: number;
  client_msg_id: string;
  content: string;
}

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
}

/** 单聊推送：上行原文 + Logic 注入的 msg_id、msg_seq、create_time、from_user_id */
export interface PushFrame {
  type: 'single_chat';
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

export type DownFrame = AckFrame | ErrorFrame | PushFrame | ReadSyncFrame | UnknownFrame;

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
    case 'error':
      return {
        type: 'error',
        clientMsgId: str(data.client_msg_id),
        message: str(data.message) ?? 'error',
      };
    case 'single_chat':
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
    type: 'single_chat',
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
