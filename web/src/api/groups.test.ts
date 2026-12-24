import { AxiosHeaders, type InternalAxiosRequestConfig } from 'axios';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { configureClient, http } from './client';
import {
  createGroup,
  disbandGroup,
  fetchGroupInfo,
  fetchGroupMembers,
  inviteGroupMembers,
  joinGroup,
  leaveGroup,
  removeGroupMember,
} from './groups';

describe('group api', () => {
  const adapter = vi.fn();

  function respond(data: unknown) {
    adapter.mockImplementation(async (config: InternalAxiosRequestConfig) => ({
      status: 200,
      statusText: '',
      headers: {},
      config,
      data,
    }));
  }

  function sentBody() {
    return JSON.parse((adapter.mock.calls[0][0] as InternalAxiosRequestConfig).data as string);
  }

  beforeEach(() => {
    adapter.mockReset();
    http.defaults.adapter = adapter;
    configureClient({ getToken: () => 'tok-1', onUnauthorized: () => undefined });
  });

  afterEach(() => {
    configureClient({ getToken: () => null, onUnauthorized: () => undefined });
  });

  it('creates a group and maps the response', async () => {
    respond({
      code: 0,
      message: 'ok',
      data: {
        group_id: 42,
        gid: 42,
        session_id: 'group:42',
        name: '项目组',
        owner_id: 7,
        member_count: 3,
      },
    });
    const group = await createGroup({ name: ' 项目组 ', memberIds: [8, 9] });
    expect(group).toEqual({
      groupId: 42,
      sessionId: 'group:42',
      name: '项目组',
      ownerId: 7,
      memberCount: 3,
    });
    const sent = adapter.mock.calls[0][0] as InternalAxiosRequestConfig;
    expect(sent.url).toBe('/api/group/create');
    expect(sentBody()).toEqual({ name: '项目组', member_ids: [8, 9] });
    expect(AxiosHeaders.from(sent.headers).get('Authorization')).toBe('Bearer tok-1');
  });

  it('maps group info and paginated members', async () => {
    respond({ code: 0, message: 'ok', data: { group_id: 42, name: '项目组', owner_id: 7, member_count: 3 } });
    await expect(fetchGroupInfo(42)).resolves.toMatchObject({
      groupId: 42,
      name: '项目组',
      ownerId: 7,
      memberCount: 3,
    });
    expect(sentBody()).toEqual({ group_id: 42 });

    adapter.mockReset();
    respond({
      code: 0,
      message: 'ok',
      data: {
        members: [{ user_id: 8, name: '小明', role: 0, join_seq: 5 }],
        has_more: true,
        next_cursor: 8,
      },
    });
    const page = await fetchGroupMembers(42, 20, 50);
    expect(page).toEqual({
      members: [{ userId: 8, name: '小明', role: 0, joinSeq: 5 }],
      hasMore: true,
      nextCursor: 8,
    });
    expect(sentBody()).toEqual({ group_id: 42, cursor: 20, limit: 50 });
  });

  it('invites, removes, leaves and disbands with expected payloads', async () => {
    respond({ code: 0, message: 'ok', data: { group_id: 42, join_seq: 9 } });
    await expect(inviteGroupMembers(42, [8, 9])).resolves.toEqual({ groupId: 42, joinSeq: 9 });
    expect(sentBody()).toEqual({ group_id: 42, member_ids: [8, 9] });

    for (const [fn, url, body] of [
      [() => removeGroupMember(42, 8), '/api/group/remove_member', { group_id: 42, user_id: 8 }],
      [() => leaveGroup(42), '/api/group/leave', { group_id: 42 }],
      [() => disbandGroup(42), '/api/group/disband', { group_id: 42 }],
    ] as const) {
      adapter.mockReset();
      respond({ code: 0, message: 'ok', data: {} });
      await fn();
      expect((adapter.mock.calls[0][0] as InternalAxiosRequestConfig).url).toBe(url);
      expect(sentBody()).toEqual(body);
    }
  });


  it('joins a group and maps join_seq / already_member', async () => {
    respond({
      code: 0,
      message: 'ok',
      data: { group_id: 42, gid: 42, join_seq: 12, already_member: false },
    });
    await expect(joinGroup(42)).resolves.toEqual({
      groupId: 42,
      joinSeq: 12,
      alreadyMember: false,
    });
    const sent = adapter.mock.calls[0][0] as InternalAxiosRequestConfig;
    expect(sent.url).toBe('/api/group/join');
    expect(sentBody()).toEqual({ group_id: 42 });
  });
});


