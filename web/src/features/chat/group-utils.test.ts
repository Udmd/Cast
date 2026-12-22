import { describe, expect, it } from 'vitest';
import { parseMemberIds } from './group-utils';

describe('parseMemberIds', () => {
  it('splits on comma, whitespace and full-width punctuation, dedupes and drops self', () => {
    expect(parseMemberIds(' 2, 3，4\n5 2\t7；', 7)).toEqual({ ids: [2, 3, 4, 5], invalid: [] });
  });

  it('reports invalid tokens and accepts empty input', () => {
    expect(parseMemberIds('abc 0 -1 12')).toEqual({ ids: [12], invalid: ['abc', '0', '-1'] });
    expect(parseMemberIds('  ')).toEqual({ ids: [], invalid: [] });
  });
});
