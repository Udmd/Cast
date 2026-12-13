import axios, { AxiosError, type AxiosRequestConfig, type AxiosResponse } from 'axios';
import { LOGIC_BASE_URL } from '../config';
import { ApiError, isUnauthorized, translateServerMessage } from './errors';
import type { Envelope } from './types';

interface ClientHooks {
  getToken: () => string | null | undefined;
  onUnauthorized: (error: ApiError) => void;
}

const hooks: ClientHooks = {
  getToken: () => null,
  onUnauthorized: () => undefined,
};

/** 由应用入口注入会话读取与 401 处理，避免 API 层依赖 UI 状态 */
export function configureClient(next: Partial<ClientHooks>) {
  Object.assign(hooks, next);
}

/** 其他通道（如 WebSocket 鉴权失败后复核）发现当前会话失效时调用 */
export function notifyUnauthorized(error: ApiError) {
  hooks.onUnauthorized(error);
}

export const http = axios.create({
  baseURL: LOGIC_BASE_URL,
  timeout: 15_000,
  headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
});

/**
 * 鉴权方式：
 * - 省略：使用当前会话 token，失效时触发全局 onUnauthorized；
 * - 字符串：使用指定 token（如 WS 断线后复核 token），不触发全局跳转；
 * - false：不带 token（登录、注册）。
 */
export type AuthOption = string | false | undefined;

function tokenFor(auth: AuthOption) {
  if (auth === false) return null;
  if (typeof auth === 'string') return auth;
  return hooks.getToken() ?? null;
}

function isEnvelope(body: unknown): body is Envelope<unknown> {
  return (
    typeof body === 'object' &&
    body !== null &&
    typeof (body as Envelope<unknown>).code === 'number'
  );
}

const httpMessages: Record<number, string> = {
  400: '请求参数有误',
  401: '登录已失效，请重新登录',
  403: '没有权限执行该操作',
  404: '请求的资源不存在',
  429: '请求过于频繁，请稍后再试',
  500: '服务器内部错误',
  502: '网关错误，后端服务暂不可用',
  503: '服务暂不可用，请稍后再试',
  504: '网关超时，请稍后再试',
};

function businessError(body: Envelope<unknown>, status: number) {
  return new ApiError(
    translateServerMessage(body.message || httpMessages[status] || '操作未完成，请稍后重试'),
    { kind: 'business', code: body.code, status, data: body.data },
  );
}

/** 把一个成功的 axios 响应解包为业务数据；code != 0 时抛出 ApiError */
export function unwrapResponse<T>(response: Pick<AxiosResponse, 'data' | 'status'>): T {
  const body = response.data as unknown;
  if (!isEnvelope(body)) {
    throw new ApiError('服务器返回了无法识别的数据', { kind: 'parse', status: response.status });
  }
  if (body.code !== 0) throw businessError(body, response.status);
  return body.data as T;
}

/** 把任意异常（axios 错误、网络错误、取消）统一转换为 ApiError */
export function toApiError(error: unknown): ApiError {
  if (error instanceof ApiError) return error;
  if (axios.isCancel(error) || (error instanceof AxiosError && error.code === 'ERR_CANCELED')) {
    return new ApiError('操作已取消', { kind: 'abort' });
  }
  if (error instanceof AxiosError) {
    const response = error.response;
    if (!response) {
      const timeout = error.code === 'ECONNABORTED' || error.code === 'ETIMEDOUT';
      return new ApiError(timeout ? '请求超时，请检查网络后重试' : '无法连接服务器，请检查网络', {
        kind: 'network',
      });
    }
    const body = response.data as unknown;
    if (isEnvelope(body)) return businessError(body, response.status);
    return new ApiError(httpMessages[response.status] || `请求失败（HTTP ${response.status}）`, {
      kind: 'http',
      status: response.status,
    });
  }
  if (error instanceof Error) return new ApiError(error.message, { kind: 'network' });
  return new ApiError('未知错误', { kind: 'network' });
}

/** Logic 的业务接口全部是 POST + JSON，经由这里发起并解包统一信封 */
export async function post<T>(
  url: string,
  data: object = {},
  auth?: AuthOption,
  config: AxiosRequestConfig = {},
): Promise<T> {
  const token = tokenFor(auth);
  const headers = token ? { Authorization: `Bearer ${token}` } : undefined;
  try {
    const response = await http.request({ ...config, method: 'POST', url, data, headers });
    return unwrapResponse<T>(response);
  } catch (error) {
    const apiError = toApiError(error);
    if (auth === undefined && token && isUnauthorized(apiError)) hooks.onUnauthorized(apiError);
    throw apiError;
  }
}
