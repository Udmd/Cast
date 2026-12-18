import { useInfiniteQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { readableError } from '../api/errors';
import { fetchHistory, markRead } from '../api/sessions';
import type { SingleSession } from '../api/types';
import { queryKeys } from '../app/query-client';
import { HISTORY_PAGE_SIZE } from '../config';
import { useSession } from '../stores/auth-store';
import { useChatStore, useLiveItems } from '../stores/chat-store';
import {
  maxSeq,
  mergeTimeline,
  messageFromHistory,
  messageKey,
  newClientMsgId,
  splitMsgId,
  type ChatMessage,
} from './messages';
import { useRealtime } from './RealtimeProvider';
import { SocketError } from './socket';

/** 标记当前查看的会话（用于判断是否弹出新消息提醒） */
export function useActiveSession(sessionId: string) {
  useEffect(() => {
    useChatStore.getState().setActiveSession(sessionId);
    return () => {
      if (useChatStore.getState().activeSessionId === sessionId) {
        useChatStore.getState().setActiveSession(null);
      }
    };
  }, [sessionId]);
}

function oldestSeq(page: ChatMessage[]) {
  let oldest = Number.POSITIVE_INFINITY;
  for (const item of page) if (item.seq !== undefined && item.seq < oldest) oldest = item.seq;
  return oldest;
}

/**
 * 会话时间线 = 分页历史（打开会话时取最新一页，向上翻页）+ 本次收发的实时条目。
 * 基础版断线重连后不会自动补拉断线期间的消息，重新打开会话或刷新页面即可从历史接口看到。
 */
export function useConversation(sessionId: string) {
  const live = useLiveItems(sessionId);
  const history = useInfiniteQuery({
    queryKey: queryKeys.history(sessionId),
    queryFn: async ({ pageParam }) => {
      const raw = await fetchHistory(sessionId, pageParam, HISTORY_PAGE_SIZE);
      return raw.map((item) => messageFromHistory(item, sessionId));
    },
    initialPageParam: 0,
    // 下一页取 msg_seq 小于本页最小序号的消息
    getNextPageParam: (page) => {
      if (page.length < HISTORY_PAGE_SIZE) return undefined;
      const oldest = oldestSeq(page);
      return Number.isFinite(oldest) && oldest > 1 ? oldest : undefined;
    },
  });

  const items = useMemo(
    () => mergeTimeline(history.data?.pages.flat() ?? [], live),
    [history.data, live],
  );

  // 历史页加载/翻页后也推进本地游标，重连 /api/sync 从已知最大 seq 继续。
  useEffect(() => {
    const seq = maxSeq(items);
    if (seq > 0) useChatStore.getState().advanceCursor(sessionId, seq);
  }, [items, sessionId]);

  return {
    items,
    isLoading: history.isPending,
    error: history.error,
    refetch: history.refetch,
    hasMore: Boolean(history.hasNextPage),
    loadingMore: history.isFetchingNextPage,
    loadMore: history.fetchNextPage,
  };
}

function useDocumentVisible() {
  const [visible, setVisible] = useState(() => document.visibilityState === 'visible');
  useEffect(() => {
    const update = () => setVisible(document.visibilityState === 'visible');
    document.addEventListener('visibilitychange', update);
    return () => document.removeEventListener('visibilitychange', update);
  }, []);
  return visible;
}

/** 正在查看且页面可见时，把已读游标推进到时间线最大序号 */
export function useMarkRead(sessionId: string, items: ChatMessage[]) {
  const queryClient = useQueryClient();
  const visible = useDocumentVisible();
  const seq = maxSeq(items);
  const marked = useRef({ sessionId, seq: 0 });
  if (marked.current.sessionId !== sessionId) marked.current = { sessionId, seq: 0 };

  useEffect(() => {
    if (!visible || !seq || seq <= marked.current.seq) return;
    const timer = setTimeout(() => {
      marked.current = { sessionId, seq };
      markRead(sessionId, seq)
        .then(() => queryClient.setQueryData(queryKeys.unread(sessionId), 0))
        .catch(() => {
          // 已读失败不打扰用户，下次有新消息时会再推进
          marked.current = { sessionId, seq: 0 };
        });
    }, 500);
    return () => clearTimeout(timer);
  }, [visible, seq, sessionId, queryClient]);
}

/** 发送单聊消息：先插入"发送中"条目，ACK 后补全序号；失败可用同一 client_msg_id 重试（服务端幂等） */
export function useSender(peerId: number, sessionId: string) {
  const socket = useRealtime();
  const session = useSession();
  const queryClient = useQueryClient();

  const deliver = useCallback(
    async (text: string, clientMsgId: string) => {
      const { upsert, patch } = useChatStore.getState();
      const key = messageKey(session.userId, clientMsgId);
      upsert({
        key,
        sessionId,
        clientMsgId,
        senderId: session.userId,
        text,
        time: Date.now(),
        status: 'sending',
        error: undefined,
      });
      try {
        if (!socket) throw new SocketError('未连接到消息服务器，请稍候重试');
        const ack = await socket.sendMessage({
          type: 'single_chat',
          to_user_id: peerId,
          client_msg_id: clientMsgId,
          content: text,
        });
        patch(sessionId, key, {
          status: 'sent',
          msgId: ack.msgId,
          seq: splitMsgId(ack.msgId)?.seq,
          error: undefined,
        });
        const known = queryClient
          .getQueryData<SingleSession[]>(queryKeys.singleSessions)
          ?.some((item) => item.sessionId === sessionId);
        if (!known) void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
      } catch (error) {
        patch(sessionId, key, { status: 'failed', error: readableError(error, '发送失败') });
      }
    },
    [socket, session.userId, sessionId, peerId, queryClient],
  );

  const send = useCallback((text: string) => deliver(text, newClientMsgId()), [deliver]);
  const retry = useCallback(
    (item: ChatMessage) => deliver(item.text, item.clientMsgId ?? newClientMsgId()),
    [deliver],
  );
  return { send, retry };
}
