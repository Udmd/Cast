import { describe, expect, it } from 'vitest';
import { resolveCometUrl, resolveLogicBase } from './config';

const http = { protocol: 'http:', hostname: '10.0.0.5', host: '10.0.0.5:9001' };
const https = { protocol: 'https:', hostname: 'im.example.com', host: 'im.example.com' };

describe('endpoint resolution', () => {
  it('defaults to the legacy ports on the current host', () => {
    expect(resolveLogicBase(undefined, http)).toBe('http://10.0.0.5:9101');
    expect(resolveCometUrl(undefined, http)).toBe('ws://10.0.0.5:9200/ws');
    expect(resolveCometUrl(undefined, https)).toBe('wss://im.example.com:9200/ws');
  });

  it('uses the same origin when set to an empty string', () => {
    expect(resolveLogicBase('', http)).toBe('');
    expect(resolveCometUrl('', https)).toBe('wss://im.example.com/ws');
  });

  it('accepts explicit values', () => {
    expect(resolveLogicBase('https://api.example.com/', http)).toBe('https://api.example.com');
    expect(resolveCometUrl('/push', http)).toBe('ws://10.0.0.5:9001/push');
    expect(resolveCometUrl('wss://push.example.com/ws', http)).toBe('wss://push.example.com/ws');
  });
});
