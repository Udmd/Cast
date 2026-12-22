import { useQueries, useQuery } from '@tanstack/react-query';
import { Badge, Button, Tooltip } from 'antd';
import { MessageCirclePlus, MessagesSquare, RefreshCw, Users } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { useNavigate, useParams } from 'react-router-dom';
import { fetchUnread, listSingleSessions } from '../api/sessions';
import type { SingleSession } from '../api/types';
import { queryKeys } from '../app/query-client';
import { Avatar } from '../components/Avatar';
import { EmptyState, ErrorState, LoadingState } from '../components/LoadState';
import '../features/chat/chat.css';
import { latestChat, sortConversations } from '../features/chat/conversations';
import { CHAT_HOME, groupChatPath, parseId, userChatPath } from '../features/chat/paths';
import { SingleConversation } from '../features/chat/SingleConversation';
import { GroupConversation } from '../features/chat/GroupConversation';
import { StartChatDialog } from '../features/chat/StartChatDialog';
import { CreateGroupDialog } from '../features/chat/CreateGroupDialog';
import { singleSessionId } from '../realtime/messages';
import { useSession } from '../stores/auth-store';
import { useChatStore } from '../stores/chat-store';
import { formatMessageTime } from '../utils/time';

/** 消息页：左侧单聊会话列表，右侧显示选中的会话 */
export function MessagesPage() {
  const session = useSession();
  const { peerId: peerParam, groupId: groupParam } = useParams();
  const [dialogOpen, setDialogOpen] = useState(false);
  const [groupDialogOpen, setGroupDialogOpen] = useState(false);

  const sessions = useQuery({
    queryKey: queryKeys.singleSessions,
    queryFn: () => listSingleSessions(),
  });
  const names = useChatStore((state) => state.names);
  const rememberName = useChatStore((state) => state.rememberName);
  useEffect(() => {
    for (const item of sessions.data ?? []) {
      rememberName(item.peerId, item.peerName);
    }
  }, [sessions.data, rememberName]);

  const peerId = parseId(peerParam);
  const groupId = parseId(groupParam);
  const validPeer = peerId !== null && peerId !== session.userId;
  const validGroup = groupId !== null;

  // 新发起、尚无消息的私聊不在服务端列表里，临时置顶
  const singles = useMemo<SingleSession[]>(() => {
    const items = sessions.data ?? [];
    if (!validPeer || items.some((item) => item.peerId === peerId)) return items;
    return [
      {
        sessionId: singleSessionId(session.userId, peerId),
        sessionType: 'single' as const,
        peerId,
        peerName: names[peerId] ?? `用户 ${peerId}`,
        lastSeq: 0,
      },
      ...items,
    ];
  }, [sessions.data, validPeer, peerId, session.userId, names]);

  const live = useChatStore((state) => state.live);
  const entries = useMemo(() => sortConversations(singles, live), [singles, live]);

  const startButton = (
    <Button
      type="primary"
      icon={<MessageCirclePlus size={16} />}
      onClick={() => setDialogOpen(true)}
    >
      发起私聊
    </Button>
  );

  const groupButton = (
    <Button icon={<Users size={16} />} onClick={() => setGroupDialogOpen(true)}>
      发起群聊
    </Button>
  );

  let main;
  if (groupParam) {
    main = validGroup ? (
      <GroupConversation key={groupId} groupId={groupId} />
    ) : (
      <InvalidTarget text="群 ID 无效" />
    );
  } else if (!peerParam) {
    main = (
      <EmptyState
        icon={<MessagesSquare size={24} />}
        title="选择一个会话"
        description="从左侧选择会话，或发起私聊 / 群聊"
        action={
          <span className="empty-actions">
            {startButton}
            {groupButton}
          </span>
        }
      />
    );
  } else if (validPeer) {
    main = <SingleConversation key={peerId} peerId={peerId} />;
  } else {
    main = <InvalidTarget text={peerId === session.userId ? '不能和自己聊天' : '用户 ID 无效'} />;
  }

  return (
    <div className={`chat-shell${peerParam || groupParam ? ' has-active' : ''}`}>
      <aside className="chat-aside" aria-label="会话列表">
        <div className="chat-aside-head">
          <div className="chat-aside-title">
            <h1>
              <span className="icon-tile">
                <MessagesSquare size={16} />
              </span>
              消息
            </h1>
            <span className="chat-aside-actions">
              <Tooltip title="刷新">
                <Button
                  type="text"
                  size="small"
                  aria-label="刷新会话"
                  icon={<RefreshCw size={15} />}
                  loading={sessions.isFetching}
                  onClick={() => void sessions.refetch()}
                />
              </Tooltip>
              <Tooltip title="发起私聊">
                <Button
                  type="primary"
                  size="small"
                  aria-label="新建会话"
                  icon={<MessageCirclePlus size={16} />}
                  onClick={() => setDialogOpen(true)}
                />
              </Tooltip>
              <Tooltip title="发起群聊">
                <Button
                  size="small"
                  aria-label="新建群聊"
                  icon={<Users size={16} />}
                  onClick={() => setGroupDialogOpen(true)}
                />
              </Tooltip>
            </span>
          </div>
        </div>
        {sessions.isPending ? (
          <LoadingState label="正在加载会话…" />
        ) : sessions.error ? (
          <ErrorState error={sessions.error} onRetry={() => void sessions.refetch()} />
        ) : entries.length === 0 ? (
          <EmptyState
            title="还没有会话"
            description="发起私聊或创建一个群聊"
            action={
              <span className="empty-actions">
                {startButton}
                {groupButton}
              </span>
            }
          />
        ) : (
          <ConversationList
            entries={entries}
            activePeer={validPeer ? peerId : null}
            activeGroup={validGroup ? groupId : null}
          />
        )}
      </aside>

      <section className="chat-main">{main}</section>

      <StartChatDialog
        open={dialogOpen}
        onClose={() => setDialogOpen(false)}
        selfId={session.userId}
      />
      <CreateGroupDialog
        open={groupDialogOpen}
        onClose={() => setGroupDialogOpen(false)}
        selfId={session.userId}
      />
    </div>
  );
}

function InvalidTarget({ text }: { text: string }) {
  const navigate = useNavigate();
  return (
    <EmptyState
      title="无法打开会话"
      description={text}
      action={
        <Button type="primary" onClick={() => navigate(CHAT_HOME)}>
          返回消息列表
        </Button>
      }
    />
  );
}

function ConversationList({
  entries,
  activePeer,
  activeGroup,
}: {
  entries: SingleSession[];
  activePeer: number | null;
  activeGroup: number | null;
}) {
  const navigate = useNavigate();
  const live = useChatStore((state) => state.live);
  const names = useChatStore((state) => state.names);
  const unread = useQueries({
    queries: entries.map((entry) => ({
      queryKey: queryKeys.unread(entry.sessionId),
      queryFn: () => fetchUnread(entry.sessionId),
      staleTime: 30_000,
    })),
  });

  return (
    <ul className="conv-list">
      {entries.map((entry, index) => {
        const active =
          entry.sessionType === 'group'
            ? entry.groupId === activeGroup
            : entry.peerId === activePeer;
        const latest = latestChat(live[entry.sessionId]);
        const preview = latest
          ? latest.text
          : entry.lastSeq > 0
            ? `共 ${entry.lastSeq} 条消息`
            : '新会话';
        const count = active ? 0 : (unread[index]?.data ?? 0);
        return (
          <li key={entry.sessionId}>
            <button
              type="button"
              className={`conv-item${active ? ' active' : ''}`}
              onClick={() =>
                navigate(
                  entry.sessionType === 'group' && entry.groupId
                    ? groupChatPath(entry.groupId)
                    : userChatPath(entry.peerId),
                )
              }
              data-testid="conversation"
              aria-current={active ? 'page' : undefined}
            >
              <Avatar
                id={entry.peerId || entry.groupId}
                name={entry.peerName}
                size={38}
              />
              <span className="conv-main">
                <span className="conv-title">
                  <span>{entry.peerName || names[entry.peerId] || `用户 ${entry.peerId}`}</span>
                  {latest ? (
                    <span className="conv-sub">{formatMessageTime(latest.time)}</span>
                  ) : null}
                </span>
                <span className="conv-sub">{preview}</span>
              </span>
              <Badge count={count} size="small" />
            </button>
          </li>
        );
      })}
    </ul>
  );
}
