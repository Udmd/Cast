import { describe, expect, it } from 'vitest';
import { parseFrame } from './frames';

describe('parseFrame', () => {
  it('parses message acks', () => {
    expect(parseFrame('{"client_msg_id":"probe-1","type":"ack","msg_id":"single:1:2-16"}')).toEqual(
      { type: 'ack', clientMsgId: 'probe-1', msgId: 'single:1:2-16' },
    );
  });

  it('parses error frames', () => {
    expect(
      parseFrame('{"client_msg_id":"probe-2","type":"error","message":"logic not available"}'),
    ).toEqual({ type: 'error', clientMsgId: 'probe-2', message: 'logic not available' });
    expect(parseFrame('{"client_msg_id":"","type":"error"}')).toEqual({
      type: 'error',
      clientMsgId: undefined,
      message: 'error',
    });
  });

  it('parses a single-chat push', () => {
    expect(
      parseFrame(
        '{"type":"single_chat","to_user_id":2,"client_msg_id":"probe-1","content":"hi bob","msg_id":"single:1:2-16","msg_seq":16,"create_time":1792820455335,"from_user_id":1}',
      ),
    ).toEqual({
      type: 'single_chat',
      sessionId: 'single:1:2',
      msgId: 'single:1:2-16',
      seq: 16,
      clientMsgId: 'probe-1',
      fromUserId: 1,
      toUserId: 2,
      time: 1792820455335,
      text: 'hi bob',
    });
  });

  it('parses from_self on a push and read_sync frames', () => {
    expect(
      parseFrame(
        '{"type":"single_chat","to_user_id":2,"client_msg_id":"c1","content":"hi","msg_id":"single:1:2-7","msg_seq":7,"from_user_id":1,"from_self":true}',
      ),
    ).toMatchObject({ type: 'single_chat', fromSelf: true, seq: 7 });
    expect(
      parseFrame('{"type":"read_sync","session_id":"single:1:2","read_seq":7,"unread":0}'),
    ).toEqual({ type: 'read_sync', sessionId: 'single:1:2', readSeq: 7, unread: 0 });
  });

  it('derives the session from the peers when msg_id is missing', () => {
    expect(
      parseFrame('{"type":"single_chat","from_user_id":5,"to_user_id":3,"content":"plain"}'),
    ).toMatchObject({ sessionId: 'single:3:5', text: 'plain' });
  });

  it('treats removed and unknown frame types as unknown', () => {
    expect(parseFrame('not json')).toEqual({ type: 'unknown', raw: 'not json' });
    expect(parseFrame('{"type":"pong"}')).toMatchObject({ type: 'unknown' });
    expect(parseFrame('{"type":"chatroom","room_id":1,"content":"x"}')).toMatchObject({
      type: 'unknown',
    });
    expect(parseFrame('{"type":"system_broadcast","scope":"all"}')).toMatchObject({
      type: 'unknown',
    });
  });
});
