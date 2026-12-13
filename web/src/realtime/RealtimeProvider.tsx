import { useQueryClient } from '@tanstack/react-query';
import { App } from 'antd';
import { MessageCircle } from 'lucide-react';
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from 'react';
import { useNavigate } from 'react-router-dom';
import { notifyUnauthorized } from '../api/client';
import { ApiError, isUnauthorized, translateServerMessage } from '../api/errors';
import { listSingleSessions } from '../api/sessions';
import type { SingleSession } from '../api/types';
import { queryKeys } from '../app/query-client';
import { COMET_WS_URL } from '../config';
import { userChatPath } from '../features/chat/paths';
import { useSession } from '../stores/auth-store';
import { useChatStore } from '../stores/chat-store';
import { messageFromPush, type DownFrame } from './frames';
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
    const { activeSessionId, upsert } = useChatStore.getState();
    switch (frame.type) {
      case 'single_chat': {
        upsert(messageFromPush(frame));
        const known = queryClient
          .getQueryData<SingleSession[]>(queryKeys.singleSessions)
          ?.some((item) => item.sessionId === frame.sessionId);
        if (!known) void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
        if (frame.sessionId !== activeSessionId && frame.fromUserId !== session.userId) {
          void queryClient.invalidateQueries({ queryKey: queryKeys.unread(frame.sessionId) });
          notification.open({
            key: frame.sessionId,
            icon: <MessageCircle size={20} color="var(--accent)" />,
            message: `用户 ${frame.fromUserId} 发来新消息`,
            description: frame.text,
            onClick: () => {
              notification.destroy(frame.sessionId);
              navigate(userChatPath(frame.fromUserId));
            },
          });
        }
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
    const next = new CometSocket({
      url: COMET_WS_URL,
      token: session.token,
      verifyToken,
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
  }, [session.token]);

  return <RealtimeContext.Provider value={socket}>{children}</RealtimeContext.Provider>;
}
