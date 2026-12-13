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
}

export function Avatar({ name, id, size = 36 }: AvatarProps) {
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
