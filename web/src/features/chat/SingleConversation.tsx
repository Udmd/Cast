import { useCallback } from 'react';
import { useNavigate } from 'react-router-dom';
import { Avatar } from '../../components/Avatar';
import { EmptyState, ErrorState, LoadingState } from '../../components/LoadState';
import {
  useActiveSession,
  useConversation,
  useMarkRead,
  useMessageActions,
  useSender,
  useTyping,
} from '../../realtime/hooks';
import { singleSessionId } from '../../realtime/messages';
import { usePeerDisplayName } from './useDisplayName';
import { useSession } from '../../stores/auth-store';
import { useChatStore } from '../../stores/chat-store';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useSendBlockedReason } from './ConnectionBadge';
import { MessageList } from './MessageList';
import { CHAT_HOME } from './paths';

export const peerName = (id: number) => `用户 ${id}`;  // fallback

export function SingleConversation({ peerId }: { peerId: number }) {
  const session = useSession();
  const navigate = useNavigate();
  const sessionId = singleSessionId(session.userId, peerId);
  useActiveSession(sessionId);
  const conversation = useConversation(sessionId);
  useMarkRead(sessionId, conversation.items);
  const { send, retry } = useSender(peerId, sessionId);
  const actions = useMessageActions(sessionId);
  const typing = useTyping(sessionId);
  const peerReadSeq = useChatStore((state) => state.peerReadSeq[sessionId] ?? 0);
  const names = useChatStore((state) => state.names);
  const displayName = usePeerDisplayName(peerId);
  const blockedReason = useSendBlockedReason();
  const nameOf = useCallback(
    (id: number) => (id === peerId ? displayName : (names[id] ?? peerName(id))),
    [peerId, displayName, names],
  );

  return (
    <>
      <ChatHeader
        onBack={() => navigate(CHAT_HOME)}
        avatar={<Avatar id={peerId} size={38} />}
        title={displayName}
        subtitle={
          <>
            <span>私聊</span>
            <span>UID {peerId}</span>
          </>
        }
      />
      {conversation.isLoading ? (
        <LoadingState label="正在加载消息…" />
      ) : conversation.error ? (
        <ErrorState error={conversation.error} onRetry={() => void conversation.refetch()} />
      ) : (
        <MessageList
          items={conversation.items}
          selfId={session.userId}
          selfName={session.name}
          nameOf={nameOf}
          hasMore={conversation.hasMore}
          loadingMore={conversation.loadingMore}
          onLoadMore={() => void conversation.loadMore()}
          onRetry={retry}
          onRecall={(item) => void actions.recall(item)}
          onDelete={(item) => void actions.remove(item)}
          peerReadSeq={peerReadSeq}
          empty={<EmptyState title="还没有消息" description="打个招呼，开始聊天吧" />}
        />
      )}
      <Composer
        onSend={(text) => void send(text)}
        onTyping={typing}
        blockedReason={blockedReason}
        placeholder={`发消息给 ${displayName}`}
      />
    </>
  );
}
