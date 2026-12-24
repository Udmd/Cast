import { useInfiniteQuery, useQuery, useQueryClient } from '@tanstack/react-query';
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
import { maxSeq } from '../../realtime/messages';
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
  const queryClient = useQueryClient();
  const sessionId = `group:${groupId}`;
  const [membersOpen, setMembersOpen] = useState(false);
  const archived = useChatStore((state) => state.leftGroups[groupId]);
  const archiveGroup = useChatStore((state) => state.archiveGroup);
  const left = Boolean(archived);
  useActiveSession(sessionId);
  const conversation = useConversation(sessionId, { enabled: !left });
  useMarkRead(sessionId, conversation.items, !left);
  const { send, retry } = useGroupSender(groupId, sessionId);
  const actions = useMessageActions(sessionId);
  const socketBlockedReason = useSendBlockedReason();
  const blockedReason = left ? '已退出群聊，无法发送消息' : socketBlockedReason;
  const names = useChatStore((state) => state.names);
  const rememberName = useChatStore((state) => state.rememberName);

  const info = useQuery({
    queryKey: queryKeys.groupInfo(groupId),
    queryFn: () => fetchGroupInfo(groupId),
    enabled: !left,
  });
  const members = useInfiniteQuery({
    queryKey: queryKeys.groupMembers(groupId),
    queryFn: ({ pageParam }) => fetchGroupMembers(groupId, pageParam, MEMBER_PAGE_SIZE),
    initialPageParam: 0,
    getNextPageParam: (last) => (last.hasMore && last.nextCursor > 0 ? last.nextCursor : undefined),
    enabled: !left,
  });
  const memberList = useMemo(
    () => members.data?.pages.flatMap((page) => page.members) ?? [],
    [members.data],
  );
  useEffect(() => {
    for (const member of memberList) rememberName(member.userId, member.name);
  }, [memberList, rememberName]);

  const displayName = archived?.name || info.data?.name || `群聊 ${groupId}`;
  const nameOf = useCallback((id: number) => names[id] ?? `用户 ${id}`, [names]);
  const memberCount = info.data?.memberCount ?? memberList.length;
  const subtitle = useMemo(
    () =>
      left ? (
        <>
          <span>已退出群聊</span>
          <span>仅查看本地聊天记录</span>
        </>
      ) : (
        <>
          <span>群聊</span>
          <span>{memberCount > 0 ? `${memberCount} 人` : `群号 ${groupId}`}</span>
        </>
      ),
    [left, memberCount, groupId],
  );

  const handleExited = useCallback(
    (_exitedGroupId: number, name: string) => {
      const lastSeq = maxSeq(conversation.items);
      archiveGroup(groupId, name, lastSeq);
      queryClient.setQueryData(queryKeys.unread(sessionId), 0);
      setMembersOpen(false);
    },
    [archiveGroup, conversation.items, groupId, queryClient, sessionId],
  );

  return (
    <>
      <ChatHeader
        onBack={() => navigate(CHAT_HOME)}
        avatar={<Avatar name={displayName} size={38} variant="group" />}
        title={displayName}
        subtitle={subtitle}
        actions={
          left ? undefined : (
            <Tooltip title="群资料与成员">
              <Button
                type="text"
                size="small"
                aria-label="群资料与成员"
                icon={<Users size={17} />}
                onClick={() => setMembersOpen(true)}
              />
            </Tooltip>
          )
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
          onRetry={left ? undefined : retry}
          onRecall={left ? undefined : (item) => void actions.recall(item)}
          onDelete={left ? undefined : (item) => void actions.remove(item)}
          empty={
            left ? (
              <EmptyState
                title="暂无本地聊天记录"
                description="你已退出该群聊，无法再发送或接收群消息"
              />
            ) : (
              <EmptyState title="还没有消息" description="在群里说点什么吧" />
            )
          }
        />
      )}
      <Composer
        onSend={(text) => {
          if (!left) void send(text);
        }}
        blockedReason={blockedReason}
        placeholder={left ? '已退出群聊' : `在 ${displayName} 中发言`}
      />
      {!left ? (
        <GroupMembersDrawer
          open={membersOpen}
          onClose={() => setMembersOpen(false)}
          groupId={groupId}
          selfId={session.userId}
          onExited={handleExited}
        />
      ) : null}
    </>
  );
}
