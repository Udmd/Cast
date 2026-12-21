/** Logic HTTP 统一信封 */
export interface Envelope<T> {
  code: number;
  message: string;
  data: T;
}

/* ---------- 线上格式（snake_case） ---------- */

export interface RawLogin {
  user_id: number;
  token: string;
  name?: string;
}

export interface RawSingleSession {
  session_id: string;
  session_type?: string;
  type?: string;
  peer_user_id: number;
  peer_name?: string;
  group_id?: number;
  group_name?: string;
  join_seq?: number;
  last_msg_seq: number;
}

export interface RawHistoryMessage {
  msg_id: string;
  client_msg_id: string;
  msg_seq: number;
  sender_id: number;
  timestamp_ms: number;
  msg_type: string;
  content: unknown;
  recalled?: boolean;
}

export interface RawSyncSession {
  session_id: string;
  latest_seq: number;
  read_seq: number;
  unread: number;
  has_more?: boolean;
  messages?: RawHistoryMessage[];
}

export interface RawSyncResponse {
  sessions?: RawSyncSession[];
}

/* ---------- 领域模型（camelCase） ---------- */

export interface Session {
  userId: number;
  token: string;
  name: string;
  account: string;
}

export interface SingleSession {
  sessionId: string;
  sessionType: 'single' | 'group';
  peerId: number;
  peerName: string;
  groupId?: number;
  lastSeq: number;
}
