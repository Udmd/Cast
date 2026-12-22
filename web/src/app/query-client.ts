import { QueryClient } from '@tanstack/react-query';
import { ApiError } from '../api/errors';

function shouldRetry(failureCount: number, error: unknown) {
  if (failureCount >= 2) return false;
  if (!(error instanceof ApiError)) return true;
  // 业务错误与 4xx 重试没有意义
  if (error.kind === 'business' || error.kind === 'abort') return false;
  return error.status === undefined || error.status >= 500;
}

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 15_000,
      retry: shouldRetry,
      refetchOnWindowFocus: false,
    },
    mutations: {
      retry: false,
    },
  },
});

export const queryKeys = {
  singleSessions: ['sessions', 'single'] as const,
  unread: (sessionId: string) => ['sessions', 'unread', sessionId] as const,
  history: (sessionId: string) => ['history', sessionId] as const,
  user: (userId: number) => ['user', userId] as const,
  group: (groupId: number) => ['group', groupId] as const,
  groupInfo: (groupId: number) => ['group', groupId, 'info'] as const,
  groupMembers: (groupId: number) => ['group', groupId, 'members'] as const,
};
