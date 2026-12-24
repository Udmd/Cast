import { Button, Dropdown, Spin, type MenuProps } from 'antd';
import { ArrowDown, CircleAlert, Loader2 } from 'lucide-react';
import { Fragment, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { Avatar } from '../../components/Avatar';
import type { ChatMessage } from '../../realtime/messages';
import { formatMessageTime, TIME_DIVIDER_GAP } from '../../utils/time';

interface MessageListProps {
  items: ChatMessage[];
  selfId: number;
  selfName: string;
  nameOf: (senderId: number) => string;
  hasMore?: boolean;
  loadingMore?: boolean;
  onLoadMore?: () => void;
  onRetry?: (item: ChatMessage) => void;
  onRecall?: (item: ChatMessage) => void;
  onDelete?: (item: ChatMessage) => void;
  /** 对方已读游标（已读回执） */
  peerReadSeq?: number;
  /** 时间线为空时的占位 */
  empty?: ReactNode;
}

/** 距底部小于该值视为"停在底部"，新消息到达时自动滚动 */
const STICK_THRESHOLD = 80;
const LOAD_MORE_THRESHOLD = 60;

export function MessageList({
  items,
  selfId,
  selfName,
  nameOf,
  hasMore,
  loadingMore,
  onLoadMore,
  onRetry,
  onRecall,
  onDelete,
  peerReadSeq = 0,
  empty,
}: MessageListProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const stick = useRef(true);
  const snapshot = useRef({ first: '', last: '', height: 0, top: 0 });
  const [unseen, setUnseen] = useState(0);

  // 向上翻页时保持视口位置；新消息到达时停在底部则跟随，否则提示"有新消息"
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const first = items[0]?.key ?? '';
    const lastItem = items[items.length - 1];
    const last = lastItem?.key ?? '';
    const prev = snapshot.current;
    if (prev.first && first !== prev.first && last === prev.last) {
      el.scrollTop = el.scrollHeight - prev.height + prev.top;
    } else if (last !== prev.last) {
      const mine = lastItem?.senderId === selfId;
      if (stick.current || mine || !prev.last) {
        el.scrollTop = el.scrollHeight;
        stick.current = true;
        setUnseen(0);
      } else {
        setUnseen((count) => count + 1);
      }
    }
    snapshot.current = { first, last, height: el.scrollHeight, top: el.scrollTop };
  }, [items, selfId]);

  function handleScroll() {
    const el = scrollRef.current;
    if (!el) return;
    stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < STICK_THRESHOLD;
    if (stick.current) setUnseen(0);
    snapshot.current.top = el.scrollTop;
    snapshot.current.height = el.scrollHeight;
    if (el.scrollTop < LOAD_MORE_THRESHOLD && hasMore && !loadingMore && onLoadMore) onLoadMore();
  }

  function scrollToBottom() {
    const el = scrollRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior: 'smooth' });
    setUnseen(0);
  }

  return (
    <div className="message-viewport">
      <div
        className="message-scroll"
        ref={scrollRef}
        onScroll={handleScroll}
        role="log"
        aria-live="polite"
        aria-label="消息列表"
      >
        {!onLoadMore ? null : hasMore ? (
          <div className="history-edge">
            {loadingMore ? (
              <Spin size="small" />
            ) : (
              <Button type="link" size="small" onClick={onLoadMore}>
                加载更早的消息
              </Button>
            )}
          </div>
        ) : items.length > 0 ? (
          <div className="history-edge">没有更早的消息了</div>
        ) : null}

        {items.length === 0 ? empty : null}

        {items.map((item, index) => {
          const prev = items[index - 1];
          const divider = !prev || item.time - prev.time > TIME_DIVIDER_GAP;
          return (
            <Fragment key={item.key}>
              {divider ? <div className="time-divider">{formatMessageTime(item.time)}</div> : null}
              <MessageRow
                item={item}
                mine={item.senderId === selfId}
                name={item.senderId === selfId ? selfName : nameOf(item.senderId)}
                onRetry={onRetry}
                onRecall={onRecall}
                onDelete={onDelete}
                read={item.seq !== undefined && item.seq <= peerReadSeq}
              />
            </Fragment>
          );
        })}
      </div>
      {unseen > 0 ? (
        <button type="button" className="new-message-pill" onClick={scrollToBottom}>
          <ArrowDown size={14} />
          {unseen} 条新消息
        </button>
      ) : null}
    </div>
  );
}

function MessageRow({
  item,
  mine,
  name,
  onRetry,
  onRecall,
  onDelete,
  read,
}: {
  item: ChatMessage;
  mine: boolean;
  name: string;
  onRetry?: (item: ChatMessage) => void;
  onRecall?: (item: ChatMessage) => void;
  onDelete?: (item: ChatMessage) => void;
  read?: boolean;
}) {
  if (item.msgType === 'recall' || item.recalled) {
    return (
      <div className="msg-row system" data-testid="message" data-recalled="true">
        <span className="msg-system">消息已撤回</span>
      </div>
    );
  }
  if (item.msgType === 'system') {
    return (
      <div className="msg-row system" data-testid="message" data-system="true">
        <span className="msg-system">{item.text}</span>
      </div>
    );
  }
  const detail = [formatMessageTime(item.time), item.seq ? `#${item.seq}` : null]
    .filter(Boolean)
    .join(' · ');
  const menuItems: MenuProps['items'] = [
    {
      key: 'recall',
      label: <span data-testid="message-menu-recall">撤回</span>,
      disabled: !mine || !onRecall,
    },
    {
      key: 'delete',
      label: <span data-testid="message-menu-delete">删除</span>,
      danger: true,
      disabled: !onDelete,
    },
  ];
  const handleMenuClick: MenuProps['onClick'] = ({ key }) => {
    if (key === 'recall') onRecall?.(item);
    else if (key === 'delete') onDelete?.(item);
  };
  const row = (
    <div
      className={`msg-row${mine ? ' mine' : ''}`}
      data-testid="message"
      data-status={item.status}
    >
      <Avatar name={name} id={item.senderId} size={34} />
      <div className="msg-body">
        <div className="msg-meta">
          <span>{name}</span>
        </div>
        <div className="msg-bubble" title={detail}>
          {item.text}
        </div>
        {mine && read ? <span className="msg-read">已读</span> : null}
        {item.status === 'sending' ? (
          <span className="msg-status">
            <Loader2 size={12} className="spin" />
            发送中
          </span>
        ) : null}
        {item.status === 'failed' ? (
          <span className="msg-status failed">
            <CircleAlert size={12} />
            {item.error || '发送失败'}
            {onRetry ? (
              <Button type="link" size="small" onClick={() => onRetry(item)}>
                重试
              </Button>
            ) : null}
          </span>
        ) : null}
      </div>
    </div>
  );
  // 已确认的消息支持右键菜单：撤回（仅自己发送的可点）/ 删除（仅自己可见）。
  if (item.status !== 'sent' || item.seq === undefined) return row;
  return (
    <Dropdown trigger={['contextMenu']} menu={{ items: menuItems, onClick: handleMenuClick }}>
      {row}
    </Dropdown>
  );
}
