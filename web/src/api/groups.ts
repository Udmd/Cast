import { post, type AuthOption } from './client';

/* ---------- 线上格式（snake_case） ---------- */

export interface RawGroupInfo {
  group_id?: number;
  gid?: number;
  session_id?: string;
  name?: string;
  owner_id?: number;
  member_count?: number;
  created_at?: number;
}

export interface RawGroupMember {
  user_id: number;
  name?: string;
  role?: number;
  join_seq?: number;
}

export interface RawGroupMemberPage {
  members?: RawGroupMember[];
  has_more?: boolean;
  next_cursor?: number;
}

/* ---------- 领域模型（camelCase） ---------- */

export interface GroupInfo {
  groupId: number;
  name: string;
  ownerId: number;
  memberCount: number;
  createdAt?: number;
}

export interface GroupMember {
  userId: number;
  name: string;
  role: number;
  joinSeq: number;
}

export interface GroupMemberPage {
  members: GroupMember[];
  hasMore: boolean;
  nextCursor: number;
}

export interface CreateGroupInput {
  name: string;
  /** 除自己以外的成员 UID；后端会自动加入创建者并去重 */
  memberIds: number[];
}

export interface CreatedGroup {
  groupId: number;
  sessionId: string;
  name: string;
  ownerId: number;
  memberCount: number;
}

/** 群资料：POST /api/group/info */
export async function fetchGroupInfo(groupId: number, auth?: AuthOption): Promise<GroupInfo> {
  const raw = await post<RawGroupInfo>('/api/group/info', { group_id: groupId }, auth);
  return {
    groupId: Number(raw.group_id || raw.gid || groupId),
    name: raw.name || `群聊 ${groupId}`,
    ownerId: Number(raw.owner_id) || 0,
    memberCount: Number(raw.member_count) || 0,
    createdAt: raw.created_at !== undefined ? Number(raw.created_at) : undefined,
  };
}

/**
 * 成员列表（按 user_id 游标分页）：POST /api/group/members
 * cursor=0 取第一页，下一页传上一页的 nextCursor。
 */
export async function fetchGroupMembers(
  groupId: number,
  cursor = 0,
  limit = 50,
  auth?: AuthOption,
): Promise<GroupMemberPage> {
  const raw = await post<RawGroupMemberPage>(
    '/api/group/members',
    { group_id: groupId, cursor, limit },
    auth,
  );
  const members = (raw.members ?? []).map((item) => ({
    userId: Number(item.user_id),
    name: item.name || `用户 ${item.user_id}`,
    role: Number(item.role) || 0,
    joinSeq: Number(item.join_seq) || 0,
  }));
  const hasMore = Boolean(raw.has_more);
  return {
    members,
    hasMore,
    nextCursor: hasMore ? Number(raw.next_cursor) || 0 : 0,
  };
}

/** 建群：POST /api/group/create */
export async function createGroup(
  input: CreateGroupInput,
  auth?: AuthOption,
): Promise<CreatedGroup> {
  const name = input.name.trim();
  const raw = await post<RawGroupInfo>(
    '/api/group/create',
    { name, member_ids: input.memberIds },
    auth,
  );
  const groupId = Number(raw.group_id || raw.gid || 0);
  return {
    groupId,
    sessionId: raw.session_id || `group:${groupId}`,
    name: raw.name || name,
    ownerId: Number(raw.owner_id) || 0,
    memberCount: Number(raw.member_count) || input.memberIds.length + 1,
  };
}

/** 主动加入群聊：POST /api/group/join */
export async function joinGroup(
  groupId: number,
  auth?: AuthOption,
): Promise<{ groupId: number; joinSeq: number; alreadyMember: boolean }> {
  const raw = await post<{
    group_id?: number;
    gid?: number;
    join_seq?: number;
    already_member?: boolean;
  }>('/api/group/join', { group_id: groupId }, auth);
  return {
    groupId: Number(raw.group_id || raw.gid || groupId),
    joinSeq: Number(raw.join_seq) || 0,
    alreadyMember: Boolean(raw.already_member),
  };
}

/** 邀请成员：POST /api/group/invite */
export async function inviteGroupMembers(
  groupId: number,
  userIds: number[],
  auth?: AuthOption,
): Promise<{ groupId: number; joinSeq: number }> {
  const raw = await post<{ group_id?: number; gid?: number; join_seq?: number }>(
    '/api/group/invite',
    { group_id: groupId, member_ids: userIds },
    auth,
  );
  return {
    groupId: Number(raw.group_id || raw.gid || groupId),
    joinSeq: Number(raw.join_seq) || 0,
  };
}

export async function removeGroupMember(
  groupId: number,
  userId: number,
  auth?: AuthOption,
): Promise<void> {
  await post<unknown>(
    '/api/group/remove_member',
    { group_id: groupId, user_id: userId },
    auth,
  );
}

export async function leaveGroup(groupId: number, auth?: AuthOption): Promise<void> {
  await post<unknown>('/api/group/leave', { group_id: groupId }, auth);
}

export async function disbandGroup(groupId: number, auth?: AuthOption): Promise<void> {
  await post<unknown>('/api/group/disband', { group_id: groupId }, auth);
}
