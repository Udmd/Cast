import { useInfiniteQuery, useQuery, useQueryClient } from '@tanstack/react-query';
import { App, Button, Drawer, Input, Popconfirm, Tag } from 'antd';
import { UserPlus, X } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { readableError } from '../../api/errors';
import {
  disbandGroup,
  fetchGroupInfo,
  fetchGroupMembers,
  inviteGroupMembers,
  leaveGroup,
  removeGroupMember,
} from '../../api/groups';
import { queryKeys } from '../../app/query-client';
import { Avatar } from '../../components/Avatar';
import { ErrorState, LoadingState } from '../../components/LoadState';
import { parseMemberIds } from './group-utils';

const MEMBER_PAGE_SIZE = 200;

interface GroupMembersDrawerProps {
  open: boolean;
  onClose: () => void;
  groupId: number;
  selfId: number;
  /** 退出/解散成功：调用方保留本地记录并切换为只读，不清本页消息缓存 */
  onExited: (groupId: number, groupName: string) => void;
}

/** 群资料抽屉：成员分页列表、邀请 / 移除、退群 / 解散 */
export function GroupMembersDrawer({ open, onClose, groupId, selfId, onExited }: GroupMembersDrawerProps) {
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [inviteText, setInviteText] = useState('');
  const [inviting, setInviting] = useState(false);
  const [removingId, setRemovingId] = useState<number | null>(null);
  const [leaving, setLeaving] = useState(false);
  const [disbanding, setDisbanding] = useState(false);

  const info = useQuery({
    queryKey: queryKeys.groupInfo(groupId),
    queryFn: () => fetchGroupInfo(groupId),
  });
  const membersQuery = useInfiniteQuery({
    queryKey: queryKeys.groupMembers(groupId),
    queryFn: ({ pageParam }) => fetchGroupMembers(groupId, pageParam, MEMBER_PAGE_SIZE),
    initialPageParam: 0,
    getNextPageParam: (last) => (last.hasMore && last.nextCursor > 0 ? last.nextCursor : undefined),
  });
  const members = useMemo(
    () => membersQuery.data?.pages.flatMap((page) => page.members) ?? [],
    [membersQuery.data],
  );

  // 每次打开群成员抽屉都主动拉取最新群资料与成员列表（群主踢人无广播，靠这里刷新）。
  useEffect(() => {
    if (!open) return;
    void queryClient.invalidateQueries({ queryKey: queryKeys.groupMembers(groupId) });
    void queryClient.invalidateQueries({ queryKey: queryKeys.groupInfo(groupId) });
  }, [open, groupId, queryClient]);

  const ownerId = info.data?.ownerId ?? 0;
  const isOwner = ownerId > 0 && ownerId === selfId;
  const ownerName = members.find((item) => item.userId === ownerId)?.name ?? `用户 ${ownerId}`;
  const memberCount = info.data?.memberCount ?? members.length;

  function refreshGroup() {
    void queryClient.invalidateQueries({ queryKey: queryKeys.group(groupId) });
    void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
  }

  function afterExit(groupName: string) {
    // 退出/解散群聊不清除本地聊天记录（history / live 都保留），仅切换为只读；
    // 服务端会拒绝后续历史/发送接口，且群成员扇出不再推给已退出用户。
    const name = groupName || info.data?.name || `群聊 ${groupId}`;
    void queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
    queryClient.setQueryData(queryKeys.unread(`group:${groupId}`), 0);
    onExited(groupId, name);
    onClose();
  }

  async function handleInvite() {
    const { ids, invalid } = parseMemberIds(inviteText, selfId);
    if (invalid.length > 0) {
      message.warning(`无效的用户 ID：${invalid.join('、')}`);
      return;
    }
    if (ids.length === 0) {
      message.warning('请输入要邀请的用户 ID');
      return;
    }
    setInviting(true);
    try {
      await inviteGroupMembers(groupId, ids);
      setInviteText('');
      message.success(`已邀请 ${ids.length} 位成员`);
      refreshGroup();
    } catch (error) {
      message.error(readableError(error, '邀请成员失败'));
    } finally {
      setInviting(false);
    }
  }

  async function handleRemove(userId: number) {
    setRemovingId(userId);
    try {
      await removeGroupMember(groupId, userId);
      message.success('已移除成员');
      refreshGroup();
    } catch (error) {
      message.error(readableError(error, '移除成员失败'));
    } finally {
      setRemovingId(null);
    }
  }

  async function handleLeave() {
    setLeaving(true);
    try {
      await leaveGroup(groupId);
      message.success('已退出群聊，本地聊天记录已保留');
      afterExit(info.data?.name || `群聊 ${groupId}`);
    } catch (error) {
      message.error(readableError(error, '退出群聊失败'));
    } finally {
      setLeaving(false);
    }
  }

  async function handleDisband() {
    setDisbanding(true);
    try {
      await disbandGroup(groupId);
      message.success('群聊已解散，本地聊天记录已保留');
      afterExit(info.data?.name || `群聊 ${groupId}`);
    } catch (error) {
      message.error(readableError(error, '解散群聊失败'));
    } finally {
      setDisbanding(false);
    }
  }

  return (
    <Drawer
      open={open}
      onClose={onClose}
      title="群资料"
      width={380}
      destroyOnHidden
    >
      {info.isPending ? (
        <LoadingState label="正在加载群资料…" />
      ) : info.error ? (
        <ErrorState error={info.error} onRetry={() => void info.refetch()} />
      ) : (
        <div className="group-panel">
          <section className="group-summary">
            <Avatar name={info.data?.name} id={groupId} size={48} variant="group" />
            <div className="group-summary-main">
              <h3>{info.data?.name || `群聊 ${groupId}`}</h3>
              <p>
                群号 {groupId} · {memberCount} 人
              </p>
              <p>群主：{ownerName}</p>
            </div>
          </section>

          <section className="group-section">
            <h4>邀请成员</h4>
            <div className="group-invite">
              <Input
                value={inviteText}
                onChange={(event) => setInviteText(event.target.value)}
                onPressEnter={() => void handleInvite()}
                placeholder="输入用户 ID，多个用逗号或空格分隔"
                disabled={inviting}
              />
              <Button
                type="primary"
                icon={<UserPlus size={15} />}
                loading={inviting}
                onClick={() => void handleInvite()}
              >
                邀请
              </Button>
            </div>
          </section>

          <section className="group-section group-members-section">
            <h4>群成员（{memberCount}）</h4>
            {membersQuery.isPending ? (
              <LoadingState label="正在加载成员…" />
            ) : membersQuery.error ? (
              <ErrorState
                error={membersQuery.error}
                onRetry={() => void membersQuery.refetch()}
              />
            ) : (
              <>
                <ul className="group-member-list">
                  {members.map((member) => (
                    <li key={member.userId} className="group-member-item">
                      <Avatar id={member.userId} name={member.name} size={32} />
                      <span className="group-member-main">
                        <span className="group-member-name">
                          {member.name}
                          {member.userId === selfId ? <Tag color="blue">我</Tag> : null}
                          {member.role >= 1 ? <Tag color="gold">群主</Tag> : null}
                        </span>
                        <span className="conv-sub">UID {member.userId}</span>
                      </span>
                      {isOwner && member.userId !== selfId && member.role < 1 ? (
                        <Popconfirm
                          title="移除该成员？"
                          description="移除后对方将无法继续发言和接收群消息。"
                          okText="移除"
                          cancelText="取消"
                          onConfirm={() => void handleRemove(member.userId)}
                        >
                          <Button
                            type="text"
                            size="small"
                            danger
                            aria-label={`移除成员 ${member.userId}`}
                            icon={<X size={14} />}
                            loading={removingId === member.userId}
                          />
                        </Popconfirm>
                      ) : null}
                    </li>
                  ))}
                </ul>
                {membersQuery.hasNextPage ? (
                  <Button
                    block
                    type="dashed"
                    loading={membersQuery.isFetchingNextPage}
                    onClick={() => void membersQuery.fetchNextPage()}
                  >
                    加载更多成员
                  </Button>
                ) : null}
              </>
            )}
          </section>

          <section className="group-section group-danger-zone">
            <Popconfirm
              title="退出群聊？"
              description={
                isOwner
                  ? memberCount > 1
                    ? '退出后群主会自动转让给最早加入的成员，本地聊天记录会保留。'
                    : '你是最后一位成员，退出后群聊将被删除，本地聊天记录会保留。'
                  : '退出后将无法发送和接收该群消息，本地聊天记录会保留。'
              }
              okText="退出"
              cancelText="取消"
              onConfirm={() => void handleLeave()}
            >
              <Button block danger loading={leaving}>
                退出群聊
              </Button>
            </Popconfirm>
            {isOwner ? (
              <Popconfirm
                title="解散群聊？"
                description="解散后所有成员将无法发送和接收该群消息，本地聊天记录会保留。"
                okText="解散"
                cancelText="取消"
                onConfirm={() => void handleDisband()}
              >
                <Button block danger type="primary" loading={disbanding}>
                  解散群聊
                </Button>
              </Popconfirm>
            ) : null}
          </section>
        </div>
      )}
    </Drawer>
  );
}
