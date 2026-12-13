const pad = (value: number) => String(value).padStart(2, '0');

function sameDay(a: Date, b: Date) {
  return (
    a.getFullYear() === b.getFullYear() &&
    a.getMonth() === b.getMonth() &&
    a.getDate() === b.getDate()
  );
}

/** 消息时间：今天 HH:mm，昨天 "昨天 HH:mm"，今年 M月D日 HH:mm，更早带年份 */
export function formatMessageTime(time: number, now = new Date()) {
  const date = new Date(time);
  const clock = `${pad(date.getHours())}:${pad(date.getMinutes())}`;
  if (sameDay(date, now)) return clock;
  const yesterday = new Date(now);
  yesterday.setDate(now.getDate() - 1);
  if (sameDay(date, yesterday)) return `昨天 ${clock}`;
  const day = `${date.getMonth() + 1}月${date.getDate()}日 ${clock}`;
  return date.getFullYear() === now.getFullYear() ? day : `${date.getFullYear()}年${day}`;
}

/** 两条消息间隔超过该值时插入时间分隔 */
export const TIME_DIVIDER_GAP = 5 * 60 * 1000;
