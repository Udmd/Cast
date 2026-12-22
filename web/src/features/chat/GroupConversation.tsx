import { useInfiniteQuery, useQuery } from '@tanstack/react-query';
import { Button, Tooltip } from 'antd';
import { Users } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { fetchGroupInfo, fetchGroupMembers } from '../../api/groups';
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
import { GroupMembersDrawer } from './GroupMembersDrawer';
import { MessageList } from './MessageList';
import { CHAT_HOME } from './paths';

const MEMBER_PAGE_SIZE = 200;

export function GroupConversation({ groupId }: { groupId: number }) {
  const session = useSession();
  const navigate = useNavigate();
  const sessionId = `group:${groupId}`;
  const [membersOpen, setMembersOpen] = useState(false);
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
  const members = useInfiniteQuery({
    queryKey: queryKeys.groupMembers(groupId),
    queryFn: ({ pageParam }) => fetchGroupMembers(groupId, pageParam, MEMBER_PAGE_SIZE),
    initialPageParam: 0,
    getNextPageParam: (last) => (last.hasMore && last.nextCursor > 0 ? last.nextCursor : undefined),
  });
  const memberList = useMemo(
    () => members.data?.pages.flatMap((page) => page.members) ?? [],
    [members.data],
  );
  useEffect(() => {
    for (const member of memberList) rememberName(member.userId, member.name);
  }, [memberList, rememberName]);

  const displayName = info.data?.name || `群聊 ${groupId}`;
  const nameOf = useCallback((id: number) => names[id] ?? `用户 ${id}`, [names]);
  const memberCount = info.data?.memberCount ?? memberList.length;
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
        actions={
          <Tooltip title="群资料与成员">
            <Button
              type="text"
              size="small"
              aria-label="群资料与成员"
              icon={<Users size={17} />}
              onClick={() => setMembersOpen(true)}
            />
          </Tooltip>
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
          empty={<EmptyState title="还没有消息" description="在群里说点什么吧" />}
        />
      )}
      <Composer
        onSend={(text) => void send(text)}
        blockedReason={blockedReason}
        placeholder={`在 ${displayName} 中发言`}
      />
      <GroupMembersDrawer
        open={membersOpen}
        onClose={() => setMembersOpen(false)}
        groupId={groupId}
        selfId={session.userId}
      />
    </>
  );
}
