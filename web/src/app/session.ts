import { configureClient } from '../api/client';
import { currentToken, useAuthStore } from '../stores/auth-store';
import { useChatStore } from '../stores/chat-store';
import { loginPathFor } from '../utils/redirect';
import { queryClient } from './query-client';
import { router } from './router';

let redirecting = false;

/** 会话失效：清空本地状态并跳转登录页（带回跳地址） */
export function expireSession() {
  if (redirecting) return;
  redirecting = true;
  useAuthStore.getState().clearSession('expired');
  useChatStore.getState().reset();
  queryClient.clear();
  const target = loginPathFor(router.state.location);
  void router.navigate(target, { replace: true }).finally(() => {
    redirecting = false;
  });
}

/** 把会话与全局 401 处理注入 API 客户端 */
export function setupSession() {
  configureClient({ getToken: currentToken, onUnauthorized: expireSession });
}
