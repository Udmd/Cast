import { beforeEach, describe, expect, it } from 'vitest';
import type { ChatMessage } from '../realtime/messages';
import { useChatStore } from './chat-store';

const pending: ChatMessage = {
  key: 'c:1:abc',
  sessionId: 'single:1:2',
  clientMsgId: 'abc',
  senderId: 1,
  text: 'hello',
  time: 1,
  status: 'sending',
};

beforeEach(() => useChatStore.getState().reset());

describe('chat store', () => {
  it('merges the server echo into the pending message with the same key', () => {
    const { upsert } = useChatStore.getState();
    upsert(pending);
    upsert({ ...pending, msgId: 'single:1:2-7', seq: 7, time: 2, status: 'sent' });
    const list = useChatStore.getState().live['single:1:2'];
    expect(list).toHaveLength(1);
    expect(list[0]).toMatchObject({ status: 'sent', seq: 7, msgId: 'single:1:2-7' });
  });

  it('patches a message in place', () => {
    const { upsert, patch } = useChatStore.getState();
    upsert(pending);
    patch('single:1:2', 'c:1:abc', { status: 'failed', error: '发送超时' });
    expect(useChatStore.getState().live['single:1:2'][0]).toMatchObject({
      status: 'failed',
      error: '发送超时',
    });
  });


  it('clears local conversation cache and hides until newer message activity', () => {
    const store = useChatStore.getState();
    store.upsert({ ...pending, seq: 3, status: 'sent', msgId: 'single:1:2-3' });
    store.hideSession('single:1:2', 3);
    expect(useChatStore.getState().hiddenSessions['single:1:2']).toBe(3);
    expect(localStorage.getItem('zvcast.hiddenSessions.v1')).toContain('single:1:2');

    // 不大于删除水位的旧消息不会让会话重新出现
    store.upsert({ ...pending, key: 'm:old', seq: 3, status: 'sent', msgId: 'single:1:2-3' });
    expect(useChatStore.getState().hiddenSessions['single:1:2']).toBe(3);

    // 新消息到来后解除隐藏
    store.upsert({ ...pending, key: 'm:new', seq: 4, status: 'sent', msgId: 'single:1:2-4' });
    expect(useChatStore.getState().hiddenSessions['single:1:2']).toBeUndefined();
  });

  it('clearLocalConversation removes live items, cursors and archived group state', () => {
    const store = useChatStore.getState();
    store.upsert({ ...pending, seq: 7, status: 'sent', msgId: 'single:1:2-7' });
    store.archiveGroup(9, '测试群', 5);
    const groupMessage: ChatMessage = {
      key: 'm:g1',
      sessionId: 'group:9',
      msgId: 'group:9-6',
      seq: 6,
      senderId: 2,
      text: 'hi',
      time: 10,
      status: 'sent',
    };
    store.upsert(groupMessage);
    store.clearLocalConversation('single:1:2');
    expect(useChatStore.getState().live['single:1:2']).toBeUndefined();
    expect(useChatStore.getState().cursors['single:1:2']).toBeUndefined();
    store.clearLocalConversation('group:9');
    expect(useChatStore.getState().live['group:9']).toBeUndefined();
    expect(useChatStore.getState().leftGroups[9]).toBeUndefined();
  });});
