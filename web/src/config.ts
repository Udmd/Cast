export const APP_NAME = import.meta.env.VITE_APP_NAME || '零声消息';
/** 历史消息每页条数 */
export const HISTORY_PAGE_SIZE = 50;
/** 单条消息最大长度 */
export const MAX_MESSAGE_LENGTH = 2000;

type Loc = Pick<Location, 'protocol' | 'hostname' | 'host'>;

/** Logic HTTP 根地址（不含 /api）。未设置时与旧版演示页一致：当前主机的 9101 端口 */
export function resolveLogicBase(value: string | undefined, loc: Loc) {
  if (value === undefined) return `${loc.protocol}//${loc.hostname}:9101`;
  return value.replace(/\/+$/, '');
}

/** Comet WebSocket 地址。未设置时为当前主机的 9200 端口 */
export function resolveCometUrl(value: string | undefined, loc: Loc) {
  const scheme = loc.protocol === 'https:' ? 'wss:' : 'ws:';
  if (value === undefined) return `${scheme}//${loc.hostname}:9200/ws`;
  if (value === '') return `${scheme}//${loc.host}/ws`;
  if (value.startsWith('/')) return `${scheme}//${loc.host}${value}`;
  return value;
}

export const LOGIC_BASE_URL = resolveLogicBase(
  import.meta.env.VITE_LOGIC_BASE_URL,
  window.location,
);
export const COMET_WS_URL = resolveCometUrl(import.meta.env.VITE_COMET_WS_URL, window.location);
