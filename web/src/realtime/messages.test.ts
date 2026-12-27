import { describe, expect, it } from 'vitest';
import {
  extractText,
  maxSeq,
  mergeTimeline,
  upsertItem,
  messageFromHistory,
  messageFromGroupSystem,
  singleSessionId,
  splitMsgId,
  type ChatMessage,
} from './messages';

function chat(partial: Partial<ChatMessage>): ChatMessage {
  return {
    key: partial.key ?? `m:${partial.msgId}`,
    sessionId: 'single:1:2',
    senderId: 1,
    text: 'x',
    time: 0,
    status: 'sent',
    ...partial,
  };
}

describe('session ids', () => {
  it('orders single-chat peers like the server', () => {
    expect(singleSessionId(7, 3)).toBe('single:3:7');
    expect(singleSessionId(3, 7)).toBe('single:3:7');
  });

  it('splits msg_id into session and seq', () => {
    expect(splitMsgId('single:1:2-16')).toEqual({ sessionId: 'single:1:2', seq: 16 });
    expect(splitMsgId('bad')).toBeNull();
    expect(splitMsgId(undefined)).toBeNull();
  });
});

describe('extractText', () => {
  it('handles every content shape the backend produces', () => {
    expect(extractText('hi')).toBe('hi');
    expect(extractText({ text: 'hi' })).toBe('hi');
    expect(extractText('{"text":"hi"}')).toBe('hi');
    expect(extractText({ type: 'single_chat', content: 'hi', msg_id: 'x' })).toBe('hi');
    expect(extractText({ type: 'single_chat', content: { text: 'hi' } })).toBe('hi');
    expect(extractText('')).toBe('[空消息]');
    expect(extractText('{not json')).toBe('{not json');
  });
});

describe('history mapping', () => {
  it('maps a persisted message', () => {
    const item = messageFromHistory(
      {
        msg_id: 'single:1:2-15',
        client_msg_id: 'c1',
        msg_seq: 15,
        sender_id: 1,
        timestamp_ms: 1000,
        msg_type: 'text',
        content: 'ws-hello',
      },
      'single:1:2',
    );
    expect(item).toMatchObject({
      key: 'c:1:c1',
      seq: 15,
      senderId: 1,
      text: 'ws-hello',
      time: 1000,
      status: 'sent',
    });
  });
});

describe('mergeTimeline', () => {
  it('sorts history by seq and drops live items already in history', () => {
    const history = [chat({ msgId: 'a-2', seq: 2 }), chat({ msgId: 'a-1', seq: 1 })];
    const live = [
      chat({ key: 'c:1:x', msgId: 'a-2', seq: 2 }),
      chat({ key: 'c:1:y', clientMsgId: 'y', status: 'sending' }),
    ];
    const merged = mergeTimeline(history, live);
    expect(merged.map((item) => item.key)).toEqual(['m:a-1', 'm:a-2', 'c:1:y']);
  });

  it('dedupes overlapping history pages by key', () => {
    const page = chat({ msgId: 'a-5', seq: 5 });
    expect(mergeTimeline([page, { ...page }], [])).toHaveLength(1);
  });

  it('computes the read cursor from confirmed messages only', () => {
    expect(maxSeq([chat({ seq: 4 }), chat({ seq: 9 }), chat({ status: 'sending' })])).toBe(9);
  });

  it('hides recalled originals and renders recall control as system notice', () => {
    const original = chat({ key: 'm:a-2', msgId: 'a-2', seq: 2, text: 'secret' });
    const recall = chat({
      key: 'm:a-3',
      msgId: 'a-3',
      seq: 3,
      senderId: 1,
      text: '消息已撤回',
      msgType: 'recall',
      recallMsgSeq: 2,
    });
    const merged = mergeTimeline([original], [recall]);
    expect(merged).toHaveLength(1);
    expect(merged[0]).toMatchObject({ msgType: 'recall', text: '消息已撤回' });
    expect(merged.some((m) => m.text === 'secret')).toBe(false);
    expect(
      messageFromHistory(
        {
          msg_id: 'single:1:2-2',
          client_msg_id: 'c1',
          msg_seq: 2,
          sender_id: 1,
          timestamp_ms: 1000,
          msg_type: 'text',
          content: '',
          recalled: true,
        },
        'single:1:2',
      ),
    ).toMatchObject({ recalled: true, text: '消息已撤回' });
  });

  it('dedupes timeline and upsert by (session_id, msg_seq)', () => {
    const a = chat({ key: 'm:a-2', msgId: 'a-2', seq: 2 });
    const b = chat({ key: 'c:1:cid', clientMsgId: 'cid', msgId: 'a-2', seq: 2 });
    expect(upsertItem([a], b)).toHaveLength(1);
    expect(mergeTimeline([a], [b])).toHaveLength(1);
  });

  it('merges delayed live pushes by key and msgId without duplicates or disorder', () => {
    const history = [
      chat({ key: 'm:s-3', msgId: 's-3', seq: 3 }),
      chat({ key: 'm:s-2', msgId: 's-2', seq: 2 }),
      chat({ key: 'm:s-1', msgId: 's-1', seq: 1 }),
    ];
    const live = [
      // 迟到回推：同 msgId 但 key 形态不同（无 client_msg_id）
      chat({ key: 'c:1:old', clientMsgId: 'old', msgId: 's-2', seq: 2, text: 'dup' }),
      // 乱序到达的新消息
      chat({ key: 'c:1:new-shot', clientMsgId: 'new-shot', msgId: 's-5', seq: 5 }),
      chat({ key: 'm:s-4', msgId: 's-4', seq: 4 }),
      chat({ key: 'c:1:new-shot', clientMsgId: 'new-shot', msgId: 's-5', seq: 5 }),
    ];
    const merged = mergeTimeline(history, live);
    expect(merged.map((item) => item.seq)).toEqual([1, 2, 3, 4, 5]);
    expect(merged.find((item) => item.seq === 2)?.text).toBe('x');
  });


  it('maps group system messages from history and realtime frames', () => {
    const fromHistory = messageFromHistory(
      {
        msg_id: 'group:9-8',
        client_msg_id: '',
        msg_seq: 8,
        sender_id: 0,
        timestamp_ms: 2000,
        msg_type: 'system',
        content: {
          type: 'group_system',
          event: 'member_leave',
          user_id: 2,
          user_name: 'Bob',
          text: 'Bob 退出了群聊',
        },
      },
      'group:9',
    );
    expect(fromHistory).toMatchObject({
      sessionId: 'group:9',
      seq: 8,
      msgType: 'system',
      text: 'Bob 退出了群聊',
      time: 2000,
    });
    const fromFrame = messageFromGroupSystem({
      type: 'group_system',
      sessionId: 'group:9',
      groupId: 9,
      event: 'member_leave',
      userId: 2,
      userName: 'Bob',
      msgId: 'group:9-8',
      seq: 8,
      time: 2000,
      text: 'Bob 退出了群聊',
    });
    expect(fromFrame).toMatchObject({
      key: 'm:group:9-8',
      sessionId: 'group:9',
      seq: 8,
      msgType: 'system',
      text: 'Bob 退出了群聊',
    });
  });});

