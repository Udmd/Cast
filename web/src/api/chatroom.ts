import { post, type AuthOption } from './client';

/** 创建聊天室请求体 */
export interface CreateChatroomInput {
  /** 聊天室名称 */
  name: string;
  /** 可选描述 */
  description?: string;
  /** 可选人数上限 */
  maxMembers?: number;
}

/** Logic 返回的聊天室线上格式（snake_case，兼容 room_id / id 两种字段） */
export interface RawChatroom {
  room_id?: number;
  id?: number;
  name?: string;
  description?: string;
  owner_id?: number;
  created_at?: number;
}

/** 前端领域模型（camelCase） */
export interface Chatroom {
  roomId: number;
  name: string;
  description?: string;
  ownerId?: number;
  createdAt?: number;
}

function toChatroom(raw: RawChatroom, fallbackName: string): Chatroom {
  return {
    roomId: Number(raw.room_id ?? raw.id ?? 0),
    name: raw.name || fallbackName,
    description: raw.description,
    ownerId: raw.owner_id !== undefined ? Number(raw.owner_id) : undefined,
    createdAt: raw.created_at !== undefined ? Number(raw.created_at) : undefined,
  };
}

function toBody(input: CreateChatroomInput) {
  const body: Record<string, string | number> = { name: input.name.trim() };
  if (input.description?.trim()) body.description = input.description.trim();
  if (input.maxMembers && input.maxMembers > 0) body.max_members = input.maxMembers;
  return body;
}

/** 新建聊天室：POST /api/chatroom/create */
export async function createChatroom(
  input: CreateChatroomInput,
  auth?: AuthOption,
): Promise<Chatroom> {
  const raw = await post<RawChatroom>('/api/chatroom/create', toBody(input), auth);
  return toChatroom(raw ?? {}, input.name.trim());
}

/** 管理员新建聊天室：POST /api/admin/chatroom/create */
export async function createAdminChatroom(
  input: CreateChatroomInput,
  auth?: AuthOption,
): Promise<Chatroom> {
  const raw = await post<RawChatroom>('/api/admin/chatroom/create', toBody(input), auth);
  return toChatroom(raw ?? {}, input.name.trim());
}
