import { Users } from 'lucide-react';

const palette = ['#0A64E8', '#139A5B', '#7A5AF8', '#D9822B', '#0E9AA7', '#C2410C'];

export function avatarColor(seed: string) {
  let hash = 0;
  for (const char of seed) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
  return palette[hash % palette.length];
}

interface AvatarProps {
  /** 有名字时取首字；否则显示 uid 末两位 */
  name?: string;
  id?: number;
  size?: number;
  /** user=私聊圆形首字头像；group=群聊圆角方形群组图标头像 */
  variant?: 'user' | 'group';
}

export function Avatar({ name, id, size = 36, variant = 'user' }: AvatarProps) {
  if (variant === 'group') {
    return (
      <span
        className="avatar avatar-group"
        aria-hidden="true"
        style={{
          width: size,
          height: size,
          background: 'linear-gradient(135deg, #0E9AA7 0%, #0A64E8 100%)',
          borderRadius: Math.round(size * 0.3),
        }}
      >
        <Users size={Math.round(size * 0.5)} strokeWidth={2.2} />
      </span>
    );
  }
  const label = name ? name.slice(0, 1).toUpperCase() : String(id ?? '?').slice(-2);
  return (
    <span
      className="avatar"
      aria-hidden="true"
      style={{
        width: size,
        height: size,
        fontSize: Math.round(size * (label.length > 1 ? 0.36 : 0.42)),
        background: avatarColor(name ?? String(id)),
      }}
    >
      {label}
    </span>
  );
}
