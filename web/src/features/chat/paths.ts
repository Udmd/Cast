/** 消息页内的会话地址（用于刷新保持与通知跳转，用户无需手动输入） */
export const CHAT_HOME = '/chat';

export function userChatPath(peerId: number) {
  return `/chat/user/${peerId}`;
}

export function groupChatPath(groupId: number) {
  return `/chat/group/${groupId}`;
}

export const ID_PATTERN = /^[1-9]\d{0,15}$/;

/** 路由参数 → 正整数 ID；非法时返回 null */
export function parseId(param: string | undefined) {
  if (!param || !ID_PATTERN.test(param)) return null;
  const id = Number(param);
  return Number.isSafeInteger(id) ? id : null;
}
