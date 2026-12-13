import { Tooltip } from 'antd';
import { useEffect, useState } from 'react';
import { useRealtime } from '../../realtime/RealtimeProvider';
import { useChatStore } from '../../stores/chat-store';

/** 顶栏连接状态；重连等待中点击可立即重连 */
export function ConnectionBadge() {
  const connection = useChatStore((state) => state.connection);
  const socket = useRealtime();
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    if (connection.status !== 'reconnecting') return;
    const timer = setInterval(() => setNow(Date.now()), 500);
    return () => clearInterval(timer);
  }, [connection.status]);

  let tone = 'off';
  let text = '未连接';
  let tip = '实时连接未建立';
  switch (connection.status) {
    case 'open':
      tone = 'ok';
      text = '已连接';
      tip = '实时消息通道正常';
      break;
    case 'connecting':
      tone = 'pending';
      text = '连接中';
      tip = '正在连接消息服务器';
      break;
    case 'reconnecting': {
      tone = 'warn';
      const seconds = connection.retryAt
        ? Math.max(0, Math.ceil((connection.retryAt - now) / 1000))
        : 0;
      text = seconds > 0 ? `${seconds}s 后重连` : '重连中';
      tip = `连接已断开（第 ${connection.attempt} 次重试），点击立即重连`;
      break;
    }
    default:
      break;
  }

  return (
    <Tooltip title={tip}>
      <button
        type="button"
        className={`conn-badge ${tone}`}
        onClick={() => socket?.reconnectNow()}
        aria-label={`连接状态：${text}`}
        data-status={connection.status}
      >
        <span className="conn-dot" />
        <span className="conn-text">{text}</span>
      </button>
    </Tooltip>
  );
}

/** 输入框是否可发送：未连接时给出原因 */
export function useSendBlockedReason() {
  const status = useChatStore((state) => state.connection.status);
  if (status === 'open') return null;
  if (status === 'reconnecting') return '连接已断开，正在重连…';
  return '正在连接消息服务器…';
}
