export const HOME_PATH = '/chat';

/** 只允许站内相对路径，防止开放重定向 */
export function safeRedirect(target: string | null | undefined, fallback = HOME_PATH) {
  if (!target || !target.startsWith('/') || target.startsWith('//') || target.startsWith('/\\')) {
    return fallback;
  }
  if (target.startsWith('/login') || target.startsWith('/register')) return fallback;
  return target;
}

export function loginPathFor(location: { pathname: string; search: string; hash?: string }) {
  const current = `${location.pathname}${location.search}${location.hash ?? ''}`;
  if (current === '/' || current.startsWith('/login') || current.startsWith('/register')) {
    return '/login';
  }
  return `/login?redirect=${encodeURIComponent(current)}`;
}
