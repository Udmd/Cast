import { Button, Spin } from 'antd';
import { CloudOff, Inbox } from 'lucide-react';
import type { ReactNode } from 'react';
import { readableError } from '../api/errors';

export function LoadingState({ label = '正在加载…' }: { label?: string }) {
  return (
    <div className="state-panel" role="status">
      <div>
        <Spin size="large" />
        <p style={{ marginTop: 14 }}>{label}</p>
      </div>
    </div>
  );
}

export function ErrorState({ error, onRetry }: { error: unknown; onRetry: () => void }) {
  return (
    <div className="state-panel" role="alert">
      <div>
        <span className="state-icon">
          <CloudOff size={24} />
        </span>
        <h3>内容加载失败</h3>
        <p>{readableError(error, '请确认后端服务可用后重试')}</p>
        <Button type="primary" onClick={onRetry}>
          重新加载
        </Button>
      </div>
    </div>
  );
}

interface EmptyStateProps {
  title: string;
  description?: string;
  icon?: ReactNode;
  action?: ReactNode;
}

export function EmptyState({ title, description, icon, action }: EmptyStateProps) {
  return (
    <div className="state-panel">
      <div>
        <span className="state-icon">{icon ?? <Inbox size={24} />}</span>
        <h3>{title}</h3>
        {description ? <p>{description}</p> : null}
        {action}
      </div>
    </div>
  );
}
