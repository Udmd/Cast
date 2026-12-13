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
});
