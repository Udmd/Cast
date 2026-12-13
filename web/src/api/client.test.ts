import { AxiosError, AxiosHeaders, type InternalAxiosRequestConfig } from 'axios';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { configureClient, http, post, toApiError, unwrapResponse } from './client';
import { ApiError, isUnauthorized, readableError } from './errors';

function axiosError(status: number | undefined, data?: unknown, code?: string) {
  const config = { headers: new AxiosHeaders() } as InternalAxiosRequestConfig;
  const response =
    status === undefined ? undefined : { status, statusText: '', data, headers: {}, config };
  return new AxiosError('boom', code, config, undefined, response);
}

describe('envelope unwrapping', () => {
  it('returns data when code is 0', () => {
    expect(
      unwrapResponse<{ a: number }>({
        status: 200,
        data: { code: 0, message: 'ok', data: { a: 1 } },
      }),
    ).toEqual({ a: 1 });
  });

  it('throws a business ApiError with a translated message when code != 0', () => {
    expect(() =>
      unwrapResponse({
        status: 200,
        data: { code: 409, message: 'account already exists', data: {} },
      }),
    ).toThrow(expect.objectContaining({ kind: 'business', code: 409, message: '账号已被注册' }));
  });

  it('rejects non-envelope bodies as parse errors', () => {
    expect(() => unwrapResponse({ status: 200, data: '<html>' })).toThrow(
      expect.objectContaining({ kind: 'parse' }),
    );
  });
});

describe('error mapping', () => {
  it('maps enveloped 4xx responses', () => {
    const error = toApiError(
      axiosError(403, { code: 403, message: 'forbidden: not a session member' }),
    );
    expect(error).toMatchObject({ kind: 'business', code: 403, status: 403 });
    expect(readableError(error)).toBe('你不是该会话的成员');
  });

  it('maps non-envelope HTTP errors by status', () => {
    expect(toApiError(axiosError(502, '<html>bad gateway</html>'))).toMatchObject({
      kind: 'http',
      status: 502,
      message: '网关错误，后端服务暂不可用',
    });
  });

  it('maps network failures and cancellations', () => {
    expect(toApiError(axiosError(undefined))).toMatchObject({ kind: 'network' });
    expect(toApiError(axiosError(undefined, undefined, 'ERR_CANCELED'))).toMatchObject({
      kind: 'abort',
    });
  });

  it('recognises expired sessions', () => {
    expect(isUnauthorized(toApiError(axiosError(401, { code: 401, message: 'x' })))).toBe(true);
    expect(isUnauthorized(toApiError(axiosError(401, '')))).toBe(true);
    expect(isUnauthorized(toApiError(axiosError(403, { code: 403, message: 'x' })))).toBe(false);
  });
});

describe('post()', () => {
  const onUnauthorized = vi.fn();
  const adapter = vi.fn();

  function respond(data: unknown, status = 200) {
    adapter.mockImplementation(async (config: InternalAxiosRequestConfig) => {
      const response = { status, statusText: '', headers: {}, config, data };
      if (status >= 400)
        throw new AxiosError('failed', 'ERR_BAD_REQUEST', config, undefined, response);
      return response;
    });
  }

  function sentAuthorization() {
    const sent = adapter.mock.calls[0][0] as InternalAxiosRequestConfig;
    return AxiosHeaders.from(sent.headers).get('Authorization');
  }

  beforeEach(() => {
    adapter.mockReset();
    http.defaults.adapter = adapter;
    configureClient({ getToken: () => 'tok-1', onUnauthorized });
  });

  afterEach(() => {
    configureClient({ getToken: () => null, onUnauthorized: () => undefined });
    onUnauthorized.mockReset();
  });

  it('sends the session token and unwraps data', async () => {
    respond({ code: 0, message: 'ok', data: { ok: true } });
    await expect(post('/api/session/list_single')).resolves.toEqual({ ok: true });
    expect(sentAuthorization()).toBe('Bearer tok-1');
  });

  it('invokes the unauthorized hook when the session token is rejected', async () => {
    respond({ code: 401, message: 'invalid or expired token', data: {} }, 401);
    await expect(post('/api/session/list_single')).rejects.toMatchObject({
      code: 401,
      message: '登录已失效，请重新登录',
    });
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });

  it('sends no token and never redirects for anonymous calls (wrong password)', async () => {
    respond({ code: 401, message: 'invalid password', data: {} }, 401);
    await expect(post('/api/login', {}, false)).rejects.toMatchObject({
      message: '账号或密码错误',
    });
    expect(sentAuthorization()).toBeFalsy();
    expect(onUnauthorized).not.toHaveBeenCalled();
  });

  it('uses an explicit token without touching the global session', async () => {
    respond({ code: 401, message: 'invalid or expired token', data: {} }, 401);
    await expect(post('/api/session/list_single', {}, 'other')).rejects.toBeInstanceOf(ApiError);
    expect(sentAuthorization()).toBe('Bearer other');
    expect(onUnauthorized).not.toHaveBeenCalled();
  });
});
