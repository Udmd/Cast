/** Logic 的业务码与 HTTP 状态码一致（见 logic/http_server.cpp HttpStatusForCode） */
export const ErrorCode = {
  OK: 0,
  BAD_REQUEST: 400,
  UNAUTHORIZED: 401,
  FORBIDDEN: 403,
  NOT_FOUND: 404,
  CONFLICT: 409,
  INTERNAL: 500,
} as const;

export type ApiErrorKind = 'network' | 'http' | 'business' | 'parse' | 'abort';

export interface ApiErrorInit {
  kind: ApiErrorKind;
  code?: number;
  status?: number;
  data?: unknown;
}

export class ApiError extends Error {
  readonly kind: ApiErrorKind;
  readonly code?: number;
  readonly status?: number;
  readonly data?: unknown;

  constructor(message: string, init: ApiErrorInit) {
    super(message);
    this.name = 'ApiError';
    this.kind = init.kind;
    this.code = init.code;
    this.status = init.status;
    this.data = init.data;
  }
}

export function isApiError(error: unknown, code?: number): error is ApiError {
  return error instanceof ApiError && (code === undefined || error.code === code);
}

/**
 * 是否为"登录态失效"：业务码 401 或裸 HTTP 401。
 * 登录接口的"密码错误"同样是 401，因此调用方只对携带 token 的请求做这个判断。
 */
export function isUnauthorized(error: unknown) {
  if (!(error instanceof ApiError)) return false;
  return (
    error.code === ErrorCode.UNAUTHORIZED || (error.status === 401 && error.code === undefined)
  );
}

/** 服务端英文提示 → 中文；未收录的原样展示 */
const serverMessages: [RegExp, string][] = [
  [/^rate limit exceeded/, '操作过于频繁，请稍后再试'],
  [/^too many login failures/, '登录失败次数过多，请稍后再试'],
  [/^invalid account or password$/, '账号或密码错误'],
  [/^group not found$/, '群聊不存在'],
  [/^group member limit exceeded/, '群成员已满'],
  [/^invalid password$/, '账号或密码错误'],
  [/^user not found/, '账号不存在，请先注册'],
  [/^account already exists$/, '账号已被注册'],
  [/^account is required$/, '请输入账号'],
  [/^invalid or expired token$/, '登录已失效，请重新登录'],
  [/^authentication required/, '请先登录'],
  [/^forbidden: not a session member$/, '你不是该会话的成员'],
  [/^logic not available$/, '消息服务暂不可用'],
  [/^recall timeout/, '超过可撤回时间，无法撤回'],
  [/^not allowed: can only recall/, '只能撤回自己发送的消息'],
  [/^message not found$/, '消息不存在或已被删除'],
  [/^message already recalled$/, '消息已撤回'],
  [/^cannot recall a recall/, '该消息不支持撤回'],
];

export function translateServerMessage(message: string) {
  for (const [pattern, text] of serverMessages) {
    if (pattern.test(message)) return text;
  }
  return message;
}

export function readableError(error: unknown, fallback = '操作失败，请稍后重试') {
  if (error instanceof Error && error.message) return translateServerMessage(error.message);
  return fallback;
}
