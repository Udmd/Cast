import { describe, expect, it } from 'vitest';
import type { SingleSession } from '../../api/types';
import type { ChatMessage } from '../../realtime/messages';
import { latestChat, sortConversations } from './conversations';

const sessions: SingleSession[] = [
  { sessionId: 'single:1:2', sessionType: 'single', peerId: 2, peerName: 'Bob', lastSeq: 3 },
  { sessionId: 'single:1:3', sessionType: 'single', peerId: 3, peerName: 'Carol', lastSeq: 1 },
  { sessionId: 'single:1:4', sessionType: 'single', peerId: 4, peerName: 'Dave', lastSeq: 0 },
];

function chat(sessionId: string, time: number): ChatMessage {
  return { key: `k${time}`, sessionId, senderId: 1, text: 't', time, status: 'sent' };
}

describe('sortConversations', () => {
  it('keeps the server order when there is no new activity', () => {
    expect(sortConversations(sessions, {}).map((item) => item.peerId)).toEqual([2, 3, 4]);
  });

  it('moves conversations with newer live messages to the top', () => {
    const live = { 'single:1:4': [chat('single:1:4', 20)], 'single:1:3': [chat('single:1:3', 10)] };
    expect(sortConversations(sessions, live).map((item) => item.peerId)).toEqual([4, 3, 2]);
  });

  it('picks the last live message', () => {
    const last = chat('single:1:2', 5);
    expect(latestChat([chat('single:1:2', 1), last])).toBe(last);
    expect(latestChat(undefined)).toBeNull();
  });
});
