import SparkMD5 from 'spark-md5';
import { post } from './client';
import type { RawLogin, Session } from './types';

/** 与旧版演示页一致：接口里的密码字段是明文的 MD5（十六进制小写） */
export function hashPassword(raw: string) {
  return SparkMD5.hash(raw);
}

function toSession(raw: RawLogin, account: string): Session {
  return {
    userId: Number(raw.user_id),
    token: raw.token,
    name: raw.name || account,
    account,
  };
}

export async function login(account: string, password: string): Promise<Session> {
  const raw = await post<RawLogin>(
    '/api/login',
    { account, password: hashPassword(password) },
    false,
  );
  return toSession(raw, account);
}

export async function register(account: string, password: string, name?: string) {
  const data: Record<string, string> = { account, password: hashPassword(password) };
  if (name) data.name = name;
  const raw = await post<RawLogin>('/api/register', data, false);
  return toSession(raw, account);
}
