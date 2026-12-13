import { describe, expect, it } from 'vitest';
import { loginPathFor, safeRedirect } from './redirect';

describe('redirect helpers', () => {
  it('only allows in-site paths', () => {
    expect(safeRedirect('/chat/user/2')).toBe('/chat/user/2');
    expect(safeRedirect('//evil.com')).toBe('/chat');
    expect(safeRedirect('https://evil.com')).toBe('/chat');
    expect(safeRedirect('/login?redirect=/x')).toBe('/chat');
    expect(safeRedirect(null)).toBe('/chat');
  });

  it('builds a login path that returns to the current page', () => {
    expect(loginPathFor({ pathname: '/chat/user/2', search: '' })).toBe(
      '/login?redirect=%2Fchat%2Fuser%2F2',
    );
    expect(loginPathFor({ pathname: '/', search: '' })).toBe('/login');
  });
});
