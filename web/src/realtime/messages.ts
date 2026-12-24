import type { RawHistoryMessage } from '../api/types';
import type { GroupSystemFrame, RecallFrame } from './frames';

/* ---------- 会话 ID ---------- */

/** 单聊会话 ID：single:<小 uid>:<大 uid>，与 Logic MakeSingleSessionId 一致 */
export function singleSessionId(a: number, b: number) {
  return `single:${Math.min(a, b)}:${Math.max(a, b)}`;
}

/** msg_id 形如 <session_id>-<msg_seq> */
export function splitMsgId(msgId: string | undefined) {
  if (!msgId) return null;
  const index = msgId.lastIndexOf('-');
  if (index <= 0) return null;
  const seq = Number(msgId.slice(index + 1));
  if (!Number.isInteger(seq)) return null;
  return { sessionId: msgId.slice(0, index), seq };
}

/** 本端生成的 client_msg_id：同 ID 同内容重发时服务端复用原 msg_seq（幂等） */
export function newClientMsgId() {
  const random =
    typeof crypto !== 'undefined' && 'randomUUID' in crypto
      ? crypto.randomUUID().replace(/-/g, '').slice(0, 12)
      : Math.random().toString(36).slice(2, 14);
  return `${Date.now().toString(36)}-${random}`;
}

/* ---------- 消息内容 ---------- */

function parseMaybeJson(value: unknown): unknown {
  if (typeof value !== 'string') return value;
  const trimmed = value.trim();
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return value;
  try {
    return JSON.parse(trimmed);
  } catch {
    return value;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * 从各种形态的 content 中取出正文：
 * - "hi"：WS 上行的 content 原文
 * - {"text":"hi"}：早期客户端
 * - {"type":"single_chat","content":"hi",...}：落盘的整帧
 */
export function extractText(content: unknown): string {
  const value = parseMaybeJson(content);
  if (value === null || value === undefined || value === '') return '[空消息]';
  if (typeof value === 'string') return value;
  if (!isRecord(value)) return JSON.stringify(value);
  if (typeof value.text === 'string') return value.text;
  const inner = parseMaybeJson(value.content);
  if (typeof inner === 'string') return inner;
  if (isRecord(inner) && typeof inner.text === 'string') return inner.text;
  return JSON.stringify(value);
}

/* ---------- 时间线条目 ---------- */

export type MessageStatus = 'sending' | 'sent' | 'failed';

export interface ChatMessage {
  /** 渲染与去重用的稳定键：有 client_msg_id 时用发送者 + client_msg_id，确认前后不变 */
  key: string;
  sessionId: string;
  msgId?: string;
  seq?: number;
  clientMsgId?: string;
  senderId: number;
  text: string;
  time: number;
  status: MessageStatus;
  error?: string;
  /** 本人其它端发来的回显（下行帧 from_self=true） */
  fromSelf?: boolean;
  /** 消息类型：text / recall 等 */
  msgType?: string;
  /** 撤回控制消息引用的被撤回原消息 msg_seq */
  recallMsgSeq?: number;
  /** 原消息已被撤回（content 已清空） */
  recalled?: boolean;
}

export function messageKey(senderId: number, clientMsgId?: string, msgId?: string) {
  if (clientMsgId) return `c:${senderId}:${clientMsgId}`;
  return `m:${msgId ?? Math.random().toString(36).slice(2)}`;
}

function recallTargetFromContent(content: unknown): number | undefined {
  const value = parseMaybeJson(content);
  if (!isRecord(value)) return undefined;
  const direct = [
    value.recall_msg_seq,
    value.target_msg_seq,
    value.recalled_msg_seq,
    value.ref_msg_seq,
    value.msg_seq,
  ]
    .map((x) => Number(x))
    .find((x) => Number.isFinite(x) && x > 0);
  if (direct !== undefined) return direct;
  const inner = parseMaybeJson(value.content);
  if (!isRecord(inner)) return undefined;
  const nested = [inner.recall_msg_seq, inner.target_msg_seq, inner.msg_seq]
    .map((x) => Number(x))
    .find((x) => Number.isFinite(x) && x > 0);
  return nested;
}

export function messageFromHistory(raw: RawHistoryMessage, sessionId: string): ChatMessage {
  const senderId = Number(raw.sender_id);
  const clientMsgId = raw.client_msg_id || undefined;
  const msgType = raw.msg_type || 'text';
  const recalled = Boolean(raw.recalled);
  const base: ChatMessage = {
    key: messageKey(senderId, clientMsgId, raw.msg_id),
    sessionId,
    msgId: raw.msg_id,
    seq: Number(raw.msg_seq),
    clientMsgId,
    senderId,
    text: recalled ? '消息已撤回' : extractText(raw.content),
    time: Number(raw.timestamp_ms) || Date.now(),
    status: 'sent',
    msgType,
    ...(recalled ? { recalled: true } : {}),
  };
  const parsedContent = parseMaybeJson(raw.content);
  const contentType =
    isRecord(parsedContent) && typeof parsedContent.type === 'string'
      ? parsedContent.type
      : '';
  if (msgType === 'system' || contentType === 'group_system') {
    base.msgType = 'system';
    base.text = extractText(raw.content) || '系统消息';
  }
  if (msgType === 'recall') {
    base.text = '消息已撤回';
    base.recallMsgSeq = recallTargetFromContent(raw.content);
  }
  return base;
}

/** 撤回控制消息实时帧 → 时间线条目（渲染层会隐藏被撤回的原文并显示“消息已撤回”） */
export function messageFromRecall(frame: RecallFrame): ChatMessage {
  const seq = frame.seq;
  return {
    key: messageKey(
      frame.fromUserId,
      undefined,
      frame.msgId ?? `recall-${frame.recallMsgSeq}-${seq ?? 'x'}`,
    ),
    sessionId: frame.sessionId,
    msgId: frame.msgId,
    seq,
    senderId: frame.fromUserId,
    text: '消息已撤回',
    time: frame.time,
    status: 'sent',
    msgType: 'recall',
    recallMsgSeq: frame.recallMsgSeq,
    ...(frame.fromSelf ? { fromSelf: true } : {}),
  };
}

/** 群系统消息实时帧 → 时间线条目（居中展示，不绑定发送人头像） */
export function messageFromGroupSystem(frame: GroupSystemFrame): ChatMessage {
  return {
    key: messageKey(
      frame.userId ?? 0,
      undefined,
      frame.msgId ?? `sys-${frame.seq ?? 'x'}`,
    ),
    sessionId: frame.sessionId,
    msgId: frame.msgId,
    seq: frame.seq,
    senderId: frame.userId ?? 0,
    text: frame.text,
    time: frame.time,
    status: 'sent',
    msgType: 'system',
  };
}

/** 去重主键之一：(session_id, msg_seq)（历史/同步/实时合并时都必须无重复） */
export function seqKey(item: Pick<ChatMessage, 'sessionId' | 'seq'>) {
  return item.seq !== undefined ? `${item.sessionId}#${item.seq}` : null;
}

/**
 * 合并历史与实时条目：
 * 历史按 msg_seq 升序；实时条目保持到达顺序接在后面，已出现在历史中的（同 key、同 msg_id
 * 或同 (session_id, msg_seq)）去掉。
 */
export function mergeTimeline(history: ChatMessage[], live: ChatMessage[]): ChatMessage[] {
  const byKey = new Map<string, ChatMessage>();
  const historySeqs = new Set<string>();
  for (const item of history) {
    byKey.set(item.key, item);
  }
  const sorted: ChatMessage[] = [];
  const msgIds = new Set<string>();
  for (const item of [...byKey.values()].sort((a, b) => seqOf(a) - seqOf(b) || a.time - b.time)) {
    const sk = seqKey(item);
    if (sk && historySeqs.has(sk)) continue;
    if (sk) historySeqs.add(sk);
    if (item.msgId) msgIds.add(item.msgId);
    sorted.push(item);
  }
  const tail = live.filter((item) => {
    if (byKey.has(item.key)) return false;
    if (item.msgId && msgIds.has(item.msgId)) return false;
    const sk = seqKey(item);
    return !(sk && historySeqs.has(sk));
  });
  // 实时条目内部也按 (session_id, msg_seq) 去重
  const seenLiveSeqs = new Set<string>();
  const dedupedTail = tail.filter((item) => {
    const sk = seqKey(item);
    if (!sk) return true;
    if (historySeqs.has(sk) || seenLiveSeqs.has(sk)) return false;
    seenLiveSeqs.add(sk);
    return true;
  });
  const combined = [...sorted, ...dedupedTail];
  // 撤回控制消息出现时，被撤回的原消息不再展示，只保留“消息已撤回”系统行；
  // 只有原消息本身带 recalled=true（且当前页没有控制消息）时也显示占位。
  const recalledTargets = new Set<string>();
  for (const item of combined) {
    if (item.msgType === 'recall' && item.recallMsgSeq !== undefined) {
      recalledTargets.add(`${item.sessionId}#${item.recallMsgSeq}`);
    }
  }
  const result: ChatMessage[] = [];
  for (const item of combined) {
    if (item.msgType === 'recall') {
      result.push({ ...item, text: '消息已撤回' });
      continue;
    }
    const sk = seqKey(item);
    if (sk && recalledTargets.has(sk)) continue;
    if (item.recalled) result.push({ ...item, text: '消息已撤回' });
    else result.push(item);
  }
  return result;
}

function seqOf(item: ChatMessage) {
  return item.seq ?? Number.MAX_SAFE_INTEGER;
}

/**
 * 同 key 或同 (session_id, msg_seq) 合并（本端待确认消息被 ACK / 服务端回推/同步补全），
 * 否则追加；超过 limit 丢弃最旧的。
 */
export function upsertItem(list: ChatMessage[], item: ChatMessage, limit = 500): ChatMessage[] {
  let index = list.findIndex((entry) => entry.key === item.key);
  if (index < 0 && item.seq !== undefined) {
    index = list.findIndex(
      (entry) => entry.sessionId === item.sessionId && entry.seq === item.seq,
    );
  }
  if (index >= 0) {
    const next = [...list];
    next[index] = { ...list[index], ...item, key: list[index].key };
    return next;
  }
  const next = [...list, item];
  return next.length > limit ? next.slice(next.length - limit) : next;
}

/** 时间线中已确认消息的最大 msg_seq，用于已读游标 */
export function maxSeq(items: ChatMessage[]) {
  let max = 0;
  for (const item of items) if (item.seq && item.seq > max) max = item.seq;
  return max;
}
