import { Button } from 'antd';
import { ArrowLeft } from 'lucide-react';
import type { ReactNode } from 'react';

interface ChatHeaderProps {
  avatar: ReactNode;
  title: ReactNode;
  subtitle?: ReactNode;
  /** 右侧操作区（如群资料 / 群成员） */
  actions?: ReactNode;
  /** 窄屏下返回会话列表 */
  onBack?: () => void;
}

export function ChatHeader({ avatar, title, subtitle, actions, onBack }: ChatHeaderProps) {
  return (
    <header className="chat-header">
      {onBack ? (
        <Button
          className="chat-back"
          type="text"
          aria-label="返回列表"
          icon={<ArrowLeft size={18} />}
          onClick={onBack}
        />
      ) : null}
      {avatar}
      <div className="chat-header-title">
        <h2>{title}</h2>
        {subtitle ? <span>{subtitle}</span> : null}
      </div>
      {actions ? <div className="chat-header-actions">{actions}</div> : null}
    </header>
  );
}
