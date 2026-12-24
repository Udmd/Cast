import { useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import { App, Badge, Button, Dropdown, Tooltip } from 'antd';
import {
  MessageCirclePlus,
  MessagesSquare,
  RefreshCw,
  Trash2,
  UserPlus,
  Users,
} from 'lucide-react';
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
import { JoinGroupDialog } from '../features/chat/JoinGroupDialog';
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
  const [joinDialogOpen, setJoinDialogOpen] = useState(false);

  const sessions = useQuery({
    queryKey: queryKeys.singleSessions,
    queryFn: () => listSingleSessions(),
  });
  const names = useChatStore((state) => state.names);
  const rememberName = useChatStore((state) => state.rememberName);
  const leftGroups = useChatStore((state) => state.leftGroups);
  const clearArchivedGroup = useChatStore((state) => state.clearArchivedGroup);
  const hiddenSessions = useChatStore((state) => state.hiddenSessions);
  const clearHiddenSession = useChatStore((state) => state.clearHiddenSession);
  const live = useChatStore((state) => state.live);
  useEffect(() => {
    for (const item of sessions.data ?? []) {
      rememberName(item.peerId, item.peerName);
      if (
        item.sessionType === 'group' &&
        item.groupId &&
        leftGroups[item.groupId] &&
        sessions.dataUpdatedAt > leftGroups[item.groupId].leftAt
      ) {
        // 重新被邀请：仅当退群之后服务端新拉取的会话列表再次包含该群时恢复正常状态，
        // 避免退群后立即 invalidate 时用到旧缓存把只读标记误清掉。
        clearArchivedGroup(item.groupId);
      }
    }
  }, [
    sessions.data,
    sessions.dataUpdatedAt,
    rememberName,
    leftGroups,
    clearArchivedGroup,
  ]);

  // 删除本地会话后，若服务端已有更新的消息（lastSeq 超过删除时水位），恢复显示该会话。
  useEffect(() => {
    for (const item of sessions.data ?? []) {
      const hiddenSeq = hiddenSessions[item.sessionId];
      if (hiddenSeq !== undefined && item.lastSeq > hiddenSeq) {
        clearHiddenSession(item.sessionId);
      }
    }
  }, [sessions.data, hiddenSessions, clearHiddenSession]);

  const peerId = parseId(peerParam);
  const groupId = parseId(groupParam);
  const validPeer = peerId !== null && peerId !== session.userId;
  const validGroup = groupId !== null;

  // 新发起、尚无消息的私聊不在服务端列表里，临时置顶；
  // 已退出群聊保留在本地列表中（只读，查看本地聊天记录）。
  const singles = useMemo<SingleSession[]>(() => {
    const items = sessions.data ?? [];
    const existingGroups = new Set(
      items
        .filter((item) => item.sessionType === 'group' && item.groupId)
        .map((item) => item.groupId as number),
    );
    const archived = Object.values(leftGroups)
      .filter((group) => !existingGroups.has(group.groupId))
      .map<SingleSession>((group) => ({
        sessionId: `group:${group.groupId}`,
        sessionType: 'group' as const,
        peerId: 0,
        peerName: group.name || `群聊 ${group.groupId}`,
        groupId: group.groupId,
        lastSeq: group.lastSeq,
      }));
    const merged = [...items, ...archived];
    // 已删除的本地会话：在出现新消息（live 或服务端 lastSeq 超过删除水位）前不显示。
    const visible = merged.filter((entry) => {
      const hiddenSeq = hiddenSessions[entry.sessionId];
      if (hiddenSeq === undefined) return true;
      if (entry.lastSeq > hiddenSeq) return true;
      const liveItems = live[entry.sessionId] ?? [];
      return liveItems.some(
        (item) => item.seq === undefined || item.seq > hiddenSeq,
      );
    });
    if (!validPeer || visible.some((item) => item.peerId === peerId)) return visible;
    return [
      {
        sessionId: singleSessionId(session.userId, peerId),
        sessionType: 'single' as const,
        peerId,
        peerName: names[peerId] ?? `用户 ${peerId}`,
        lastSeq: 0,
      },
      ...visible,
    ];
  }, [
    sessions.data,
    leftGroups,
    hiddenSessions,
    live,
    validPeer,
    peerId,
    session.userId,
    names,
  ]);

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

  const joinButton = (
    <Button icon={<UserPlus size={16} />} onClick={() => setJoinDialogOpen(true)}>
      加入群聊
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
        description="从左侧选择会话，或发起私聊 / 群聊 / 加入群聊"
        action={
          <span className="empty-actions">
            {startButton}
            {groupButton}
            {joinButton}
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
              <Tooltip title="加入群聊">
                <Button
                  size="small"
                  aria-label="加入群聊"
                  icon={<UserPlus size={16} />}
                  onClick={() => setJoinDialogOpen(true)}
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
            description="发起私聊、创建或加入群聊"
            action={
              <span className="empty-actions">
                {startButton}
                {groupButton}
                {joinButton}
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
      <JoinGroupDialog
        open={joinDialogOpen}
        onClose={() => setJoinDialogOpen(false)}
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
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const live = useChatStore((state) => state.live);
  const names = useChatStore((state) => state.names);
  const leftGroups = useChatStore((state) => state.leftGroups);
  const isLeftGroup = (entry: SingleSession) =>
    entry.sessionType === 'group' && entry.groupId ? Boolean(leftGroups[entry.groupId]) : false;
  const unread = useQueries({
    queries: entries.map((entry) => ({
      queryKey: queryKeys.unread(entry.sessionId),
      queryFn: () => fetchUnread(entry.sessionId),
      staleTime: 30_000,
      enabled: !isLeftGroup(entry),
    })),
  });

  function handleDeleteLocal(entry: SingleSession) {
    const state = useChatStore.getState();
    const liveItems = state.live[entry.sessionId] ?? [];
    let maxSeq = entry.lastSeq;
    for (const item of liveItems) {
      if (item.seq !== undefined && item.seq > maxSeq) maxSeq = item.seq;
    }
    const active =
      entry.sessionType === 'group' ? entry.groupId === activeGroup : entry.peerId === activePeer;
    const archived =
      entry.sessionType === 'group' && entry.groupId
        ? Boolean(state.leftGroups[entry.groupId])
        : false;
    state.clearLocalConversation(entry.sessionId);
    if (archived) {
      state.clearHiddenSession(entry.sessionId);
    } else {
      // 单聊/仍在的群聊：服务端会话列表仍会返回该会话，用本地隐藏水位保持列表隐藏，
      // 直到有新消息（live seq > hiddenSeq 或服务端 lastSeq 增长）后重新出现。
      state.hideSession(entry.sessionId, maxSeq);
    }
    queryClient.removeQueries({ queryKey: queryKeys.history(entry.sessionId) });
    queryClient.removeQueries({ queryKey: queryKeys.unread(entry.sessionId) });
    if (entry.sessionType === 'group' && entry.groupId) {
      queryClient.removeQueries({ queryKey: queryKeys.group(entry.groupId) });
    }
    message.success('已删除本地会话');
    if (active) navigate(CHAT_HOME);
  }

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
        const count = active || isLeftGroup(entry) ? 0 : (unread[index]?.data ?? 0);
        const menu = {
          items: [
            {
              key: 'delete-local',
              label: '删除本地会话',
              danger: true,
              icon: <Trash2 size={14} />,
            },
          ],
          onClick: () => handleDeleteLocal(entry),
        };
        return (
          <li key={entry.sessionId} className="conv-row">
            <Dropdown trigger={['contextMenu']} menu={menu}>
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
                  variant={entry.sessionType === 'group' ? 'group' : 'user'}
                />
                <span className="conv-main">
                  <span className="conv-title">
                    <span>
                      {entry.peerName || names[entry.peerId] || `用户 ${entry.peerId}`}
                      {isLeftGroup(entry) ? <em className="conv-archived">已退出</em> : null}
                    </span>
                    {latest ? (
                      <span className="conv-sub">{formatMessageTime(latest.time)}</span>
                    ) : null}
                  </span>
                  <span className="conv-sub">{preview}</span>
                </span>
                <Badge count={count} size="small" />
              </button>
            </Dropdown>
            <Tooltip title="删除本地会话">
              <Button
                className="conv-delete"
                type="text"
                size="small"
                danger
                aria-label={`删除本地会话：${entry.peerName}`}
                icon={<Trash2 size={14} />}
                onClick={() => handleDeleteLocal(entry)}
              />
            </Tooltip>
          </li>
        );
      })}
    </ul>
  );
}
