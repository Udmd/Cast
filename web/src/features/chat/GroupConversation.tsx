import { useQuery } from '@tanstack/react-query';
import { useCallback, useEffect, useMemo } from 'react';
import { useNavigate } from 'react-router-dom';
import { fetchGroupInfo, fetchGroupMembers } from '../../api/sessions';
import { queryKeys } from '../../app/query-client';
import { Avatar } from '../../components/Avatar';
import { EmptyState, ErrorState, LoadingState } from '../../components/LoadState';
import {
  useActiveSession,
  useConversation,
  useGroupSender,
  useMarkRead,
  useMessageActions,
} from '../../realtime/hooks';
import { useSession } from '../../stores/auth-store';
import { useChatStore } from '../../stores/chat-store';
import { ChatHeader } from './ChatHeader';
import { Composer } from './Composer';
import { useSendBlockedReason } from './ConnectionBadge';
import { MessageList } from './MessageList';
import { CHAT_HOME } from './paths';

export function GroupConversation({ groupId }: { groupId: number }) {
  const session = useSession();
  const navigate = useNavigate();
  const sessionId = `group:${groupId}`;
  useActiveSession(sessionId);
  const conversation = useConversation(sessionId);
  useMarkRead(sessionId, conversation.items);
  const { send, retry } = useGroupSender(groupId, sessionId);
  const actions = useMessageActions(sessionId);
  const blockedReason = useSendBlockedReason();
  const names = useChatStore((state) => state.names);
  const rememberName = useChatStore((state) => state.rememberName);


  const info = useQuery({
    queryKey: queryKeys.groupInfo(groupId),
    queryFn: () => fetchGroupInfo(groupId),
  });
  const members = useQuery({
    queryKey: queryKeys.groupMembers(groupId),
    queryFn: () => fetchGroupMembers(groupId, 0, 200),
  });
  useEffect(() => {
    for (const m of members.data ?? []) rememberName(m.user_id, m.name);
  }, [members.data, rememberName]);

  const displayName = info.data?.name || `群聊 ${groupId}`;
  const nameOf = useCallback(
    (id: number) => names[id] ?? `用户 ${id}`,
    [names],
  );
  const memberCount = info.data?.memberCount ?? members.data?.length ?? 0;
  const subtitle = useMemo(
    () => (
      <>
        <span>群聊</span>
        <span>{memberCount > 0 ? `${memberCount} 人` : `群号 ${groupId}`}</span>
      </>
    ),
    [memberCount, groupId],
  );

  return (
    <>
      <ChatHeader
        onBack={() => navigate(CHAT_HOME)}
        avatar={<Avatar name={displayName} size={38} />}
        title={displayName}
        subtitle={subtitle}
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
          onDelete={(item) => void actions.remove(item)}
          empty={<EmptyState title="还没有消息" description="在群里说点什么吧" />}
        />
      )}
      <Composer
        onSend={(text) => void send(text)}
        blockedReason={blockedReason}
        placeholder={`在 ${displayName} 中发言`}
      />
    </>
  );
}
