import { Button, Input } from 'antd';
import { SendHorizontal } from 'lucide-react';
import { useState } from 'react';
import { MAX_MESSAGE_LENGTH } from '../../config';

interface ComposerProps {
  onSend: (text: string) => void;
  /** 输入内容变化时触发（节流后上报 typing） */
  onTyping?: () => void;
  /** 不可发送时的原因（如"正在连接…"）；为空表示可发送 */
  blockedReason?: string | null;
  placeholder?: string;
}

/** Enter 发送、Shift+Enter 换行；输入法组合中按 Enter 不发送 */
export function Composer({ onSend, onTyping, blockedReason, placeholder = '输入消息…' }: ComposerProps) {
  const [text, setText] = useState('');
  const blocked = Boolean(blockedReason);
  const canSend = text.trim().length > 0 && !blocked;

  function submit() {
    const value = text.trim();
    if (!value || blocked) return;
    onSend(value);
    setText('');
  }

  return (
    <div className="composer">
      <Input.TextArea
        value={text}
        onChange={(event) => {
          setText(event.target.value);
          if (event.target.value.trim()) onTyping?.();
        }}
        onKeyDown={(event) => {
          if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) {
            event.preventDefault();
            submit();
          }
        }}
        autoSize={{ minRows: 1, maxRows: 5 }}
        maxLength={MAX_MESSAGE_LENGTH}
        placeholder={blockedReason || placeholder}
        aria-label="消息内容"
        title="Enter 发送，Shift+Enter 换行"
      />
      <Button
        type="primary"
        icon={<SendHorizontal size={16} />}
        onClick={submit}
        disabled={!canSend}
      >
        发送
      </Button>
    </div>
  );
}
