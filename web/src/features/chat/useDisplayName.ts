import { useQuery } from '@tanstack/react-query';
import { useEffect } from 'react';
import { fetchUserInfo } from '../../api/sessions';
import { queryKeys } from '../../app/query-client';
import { useChatStore } from '../../stores/chat-store';

/** 解析用户展示名：优先会话列表/缓存，缺失时查询 /api/user/info。 */
export function usePeerDisplayName(peerId: number) {
  const stored = useChatStore((state) => state.names[peerId]);
  const rememberName = useChatStore((state) => state.rememberName);
  const info = useQuery({
    queryKey: queryKeys.user(peerId),
    queryFn: () => fetchUserInfo(peerId),
    enabled: peerId > 0 && !stored,
    staleTime: 60_000,
  });
  useEffect(() => {
    if (info.data?.name) rememberName(peerId, info.data.name);
  }, [info.data, peerId, rememberName]);
  return stored || info.data?.name || `用户 ${peerId}`;
}
