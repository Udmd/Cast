import { useAuthStore } from '../stores/auth-store';
import { useChatStore } from '../stores/chat-store';
import { queryClient } from './query-client';

/** 主动退出登录（Logic 没有登出接口，token 由服务端 TTL 回收） */
export function signOut() {
  useAuthStore.getState().clearSession('logout');
  useChatStore.getState().reset();
  queryClient.clear();
}
