import { useQueryClient } from '@tanstack/react-query';
import { App } from 'antd';
import { MessageCircle } from 'lucide-react';
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from 'react';
import { useNavigate } from 'react-router-dom';
import { notifyUnauthorized } from '../api/client';
import { ApiError, isUnauthorized, translateServerMessage } from '../api/errors';
import { listSingleSessions, syncSessions } from '../api/sessions';
import type { SingleSession } from '../api/types';
import { queryKeys } from '../app/query-client';
import { COMET_WS_URL } from '../config';
import { groupChatPath, userChatPath } from '../features/chat/paths';
import { useSession } from '../stores/auth-store';
import { useChatStore } from '../stores/chat-store';
import { messageFromPush, type DownFrame } from './frames';
import {
  messageFromGroupSystem,
  messageFromHistory,
  messageFromRecall,
} from './messages';
import { CometSocket } from './socket';

const RealtimeContext = createContext<CometSocket | null>(null);

/** 当前会话的 Comet 连接（建连前为 null） */
export function useRealtime() {
  return useContext(RealtimeContext);
}

/** 校验 token：能列出会话即有效 */
export async function verifyToken(token: string) {
  try {
    await listSingleSessions(token);
    return true;
  } catch (error) {
    return !isUnauthorized(error);
  }
}

/**
 * 登录后持有唯一的 Comet 连接，把下行帧分发到 chat-store 与 react-query 缓存，
 * 并对非当前会话的消息弹出提醒。
 */
export function RealtimeProvider({ children }: { children: ReactNode }) {
  const session = useSession();
  const queryClient = useQueryClient();
  const { notification, message } = App.useApp();
  const navigate = useNavigate();
  const [socket, setSocket] = useState<CometSocket | null>(null);

  const handleFrame = (frame: DownFrame) => {
    const { activeSessionId, upsert, leftGroups } = useChatStore.getState();
    switch (frame.type) {
      case 'single_chat':
      case 'group_chat': {
        if (frame.sessionId.startsWith('group:')) {
          const gid = Number(frame.sessionId.slice('group:'.length));
          if (gid > 0 && leftGroups[gid]) break;
        }
        upsert(messageFromPush(frame));
        const known = queryClient
          .getQueryData<SingleSession[]>(queryKeys.singleSessions)
          ?.some((item) => item.sessionId === frame.sessionId);
        if (!known) void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
        if (
          !frame.fromSelf &&
          frame.sessionId !== activeSessionId &&
          frame.fromUserId !== session.userId
        ) {
          void queryClient.invalidateQueries({ queryKey: queryKeys.unread(frame.sessionId) });
          const sessionRow = queryClient
            .getQueryData<SingleSession[]>(queryKeys.singleSessions)
            ?.find((item) => item.sessionId === frame.sessionId);
          const isGroup = frame.type === 'group_chat';
          const fromName =
            useChatStore.getState().names[frame.fromUserId] ??
            (isGroup ? `用户 ${frame.fromUserId}` : sessionRow?.peerName) ??
            `用户 ${frame.fromUserId}`;
          const title =
            isGroup && sessionRow
              ? `${sessionRow.peerName} · ${fromName} 发来新消息`
              : `${fromName} 发来新消息`;
          notification.open({
            key: frame.sessionId,
            icon: <MessageCircle size={20} color="var(--accent)" />,
            message: title,
            description: frame.text,
            onClick: () => {
              notification.destroy(frame.sessionId);
              if (frame.sessionId.startsWith('group:')) {
                navigate(groupChatPath(Number(frame.sessionId.split(':')[1]) || 0));
              } else {
                navigate(userChatPath(frame.fromUserId));
              }
            },
          });
        }
        break;
      }
      case 'recall': {
        if (frame.sessionId.startsWith('group:')) {
          const gid = Number(frame.sessionId.slice('group:'.length));
          if (gid > 0 && leftGroups[gid]) break;
        }
        upsert(messageFromRecall(frame));
        const known = queryClient
          .getQueryData<SingleSession[]>(queryKeys.singleSessions)
          ?.some((item) => item.sessionId === frame.sessionId);
        if (!known) void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
        if (!frame.fromSelf && frame.sessionId !== activeSessionId && frame.fromUserId !== session.userId) {
          void queryClient.invalidateQueries({ queryKey: queryKeys.unread(frame.sessionId) });
        }
        break;
      }
      case 'group_system': {
        if (frame.sessionId.startsWith('group:')) {
          const gid =
            frame.groupId ?? Number(frame.sessionId.slice('group:'.length));
          const selfJoined =
            frame.event === 'member_join' && frame.userId === session.userId;
          if (gid > 0 && leftGroups[gid] && !selfJoined) break;
          if (gid > 0 && selfJoined) {
            // 之前退过群、现在被重新邀请：恢复正常群聊状态
            useChatStore.getState().clearArchivedGroup(gid);
          }
          upsert(messageFromGroupSystem(frame));
          if (gid > 0) {
            // 成员加入/退出通告同时刷新群资料、成员列表与会话列表
            void queryClient.invalidateQueries({
              queryKey: queryKeys.groupMembers(gid),
            });
            void queryClient.invalidateQueries({
              queryKey: queryKeys.groupInfo(gid),
            });
            void queryClient.invalidateQueries({
              queryKey: queryKeys.singleSessions,
            });
          }
          if (frame.sessionId !== activeSessionId) {
            void queryClient.invalidateQueries({
              queryKey: queryKeys.unread(frame.sessionId),
            });
          }
        }
        break;
      }
      case 'read_sync': {
        // 本人在另一端的已读游标推进：直接更新该会话未读缓存（通常清零）。
        queryClient.setQueryData(queryKeys.unread(frame.sessionId), frame.unread ?? 0);
        break;
      }
      case 'read_receipt': {
        if (frame.readSeq !== undefined) {
          useChatStore.getState().setPeerReadSeq(frame.sessionId, frame.readSeq);
        }
        break;
      }
      case 'typing': {
        useChatStore.getState().setTyping(frame.sessionId, Date.now());
        break;
      }
      case 'error':
        // 带 client_msg_id 的已由发送方的 Promise 处理
        if (!frame.clientMsgId) message.error(translateServerMessage(frame.message));
        break;
      default:
        break;
    }
  };

  const handlerRef = useRef(handleFrame);
  useEffect(() => {
    handlerRef.current = handleFrame;
  });

  useEffect(() => {
    // 每次 WS 打开（首次与重连）先做增量同步，再恢复实时帧处理。
    const runSync = async () => {
      const { cursors, upsert, advanceCursor } = useChatStore.getState();
      const updates = await syncSessions(cursors);
      let hasAny = false;
      const refreshGroups = new Set<number>();
      for (const update of updates) {
        const sessionId = update.session_id;
        if (!sessionId) continue;
        for (const raw of update.messages ?? []) {
          const converted = messageFromHistory(raw, sessionId);
          upsert(converted);
          if (sessionId.startsWith('group:') && converted.msgType === 'system') {
            const gid = Number(sessionId.slice('group:'.length));
            if (gid > 0) refreshGroups.add(gid);
          }
        }
        advanceCursor(sessionId, Number(update.latest_seq) || 0);
        queryClient.setQueryData(queryKeys.unread(sessionId), Number(update.unread) || 0);
        hasAny = true;
      }
      for (const gid of refreshGroups) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.groupMembers(gid) });
        void queryClient.invalidateQueries({ queryKey: queryKeys.groupInfo(gid) });
      }
      if (hasAny) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
      }
    };
    const next = new CometSocket({
      url: COMET_WS_URL,
      token: session.token,
      verifyToken,
      onConnected: runSync,
      onFrame: (frame) => handlerRef.current(frame),
      onState: (state) => useChatStore.getState().setConnection(state),
      onUnauthorized: () =>
        notifyUnauthorized(new ApiError('登录已失效，请重新登录', { kind: 'business', code: 401 })),
    });
    setSocket(next);
    next.start();
    const reconnect = () => next.reconnectNow();
    window.addEventListener('online', reconnect);
    return () => {
      window.removeEventListener('online', reconnect);
      next.stop();
      setSocket(null);
    };
  }, [session.token, queryClient]);

  return <RealtimeContext.Provider value={socket}>{children}</RealtimeContext.Provider>;
}
