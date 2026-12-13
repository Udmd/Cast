import { useId } from 'react';

/** 原创标志：蓝色渐变圆角方块 + 白色对话气泡（与 public/favicon.svg 一致） */
export function Logo({ size = 26 }: { size?: number }) {
  const gradientId = `logo-gradient-${useId().replace(/:/g, '')}`;
  return (
    <svg width={size} height={size} viewBox="0 0 64 64" role="img" aria-hidden="true">
      <defs>
        <linearGradient id={gradientId} x1="0" y1="0" x2="1" y2="1">
          <stop offset="0" stopColor="#4D94FF" />
          <stop offset="1" stopColor="#0A64E8" />
        </linearGradient>
      </defs>
      <rect width="64" height="64" rx="15" fill={`url(#${gradientId})`} />
      <path
        d="M17 22a6 6 0 0 1 6-6h18a6 6 0 0 1 6 6v13a6 6 0 0 1-6 6H30l-8 7v-7a6 6 0 0 1-5-6z"
        fill="#fff"
      />
      <circle cx="25" cy="28.5" r="2.6" fill="#0A64E8" />
      <circle cx="32" cy="28.5" r="2.6" fill="#0A64E8" />
      <circle cx="39" cy="28.5" r="2.6" fill="#0A64E8" />
    </svg>
  );
}
