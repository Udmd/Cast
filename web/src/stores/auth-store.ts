import { create } from 'zustand';
import { createJSONStorage, persist } from 'zustand/middleware';
import type { Session } from '../api/types';

export const SESSION_STORAGE_KEY = 'zvcast-session';

interface AuthState {
  session: Session | null;
  /** 主动退出登录（而非会话失效），此时跳转 /login 不带 redirect */
  loggedOut: boolean;
  setSession: (session: Session) => void;
  /** reason = 'logout' 表示用户主动退出 */
  clearSession: (reason?: 'logout' | 'expired') => void;
}

export const useAuthStore = create<AuthState>()(
  persist(
    (set) => ({
      session: null,
      loggedOut: false,
      setSession: (session) => set({ session, loggedOut: false }),
      clearSession: (reason = 'expired') => set({ session: null, loggedOut: reason === 'logout' }),
    }),
    {
      name: SESSION_STORAGE_KEY,
      storage: createJSONStorage(() => localStorage),
      partialize: (state) => ({ session: state.session }),
    },
  ),
);

/** 服务端 token 没有下发过期时间，有效性由首个请求 / WS 换票时校验 */
export function isSessionValid(session: Session | null): session is Session {
  return Boolean(session?.token && session.userId);
}

/** 供非 React 代码读取当前 token */
export function currentToken() {
  const { session } = useAuthStore.getState();
  return isSessionValid(session) ? session.token : null;
}

/** 当前登录用户（受保护路由内使用） */
export function useSession() {
  const session = useAuthStore((state) => state.session);
  if (!session) throw new Error('useSession must be used inside a protected route');
  return session;
}
