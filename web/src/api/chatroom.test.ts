import { AxiosHeaders, type InternalAxiosRequestConfig } from 'axios';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createAdminChatroom, createChatroom } from './chatroom';
import { configureClient, http } from './client';

describe('chatroom api', () => {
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

  beforeEach(() => {
    adapter.mockReset();
    http.defaults.adapter = adapter;
    configureClient({ getToken: () => 'tok-1', onUnauthorized: () => undefined });
  });

  afterEach(() => {
    configureClient({ getToken: () => null, onUnauthorized: () => undefined });
  });

  it('creates a chatroom and maps the response', async () => {
    respond({ code: 0, message: 'ok', data: { room_id: 1001, name: '技术交流' } });
    const room = await createChatroom({
      name: ' 技术交流 ',
      description: ' 闲聊 ',
      maxMembers: 200,
    });
    expect(room).toMatchObject({ roomId: 1001, name: '技术交流' });
    const sent = adapter.mock.calls[0][0] as InternalAxiosRequestConfig;
    expect(sent.url).toBe('/api/chatroom/create');
    expect(sent.method).toBe('post');
    expect(JSON.parse(sent.data as string)).toEqual({
      name: '技术交流',
      description: '闲聊',
      max_members: 200,
    });
    expect(AxiosHeaders.from(sent.headers).get('Authorization')).toBe('Bearer tok-1');
  });

  it('supports the admin create endpoint and id alias', async () => {
    respond({ code: 0, message: 'ok', data: { id: 7 } });
    const room = await createAdminChatroom({ name: '运营群' });
    expect(room).toMatchObject({ roomId: 7, name: '运营群' });
    expect((adapter.mock.calls[0][0] as InternalAxiosRequestConfig).url).toBe(
      '/api/admin/chatroom/create',
    );
  });
});
