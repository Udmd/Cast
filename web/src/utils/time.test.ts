import { describe, expect, it } from 'vitest';
import { formatMessageTime } from './time';

describe('formatMessageTime', () => {
  const now = new Date(2026, 9, 24, 15, 0, 0);

  it('formats relative to today', () => {
    expect(formatMessageTime(new Date(2026, 9, 24, 9, 5).getTime(), now)).toBe('09:05');
    expect(formatMessageTime(new Date(2026, 9, 23, 22, 30).getTime(), now)).toBe('昨天 22:30');
    expect(formatMessageTime(new Date(2026, 2, 1, 8, 0).getTime(), now)).toBe('3月1日 08:00');
    expect(formatMessageTime(new Date(2025, 11, 31, 23, 59).getTime(), now)).toBe(
      '2025年12月31日 23:59',
    );
  });
});
