import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import { immersiveCssVars, lightTheme, rootCssVars } from './theme';

const tokensCss = readFileSync(resolve(process.cwd(), 'src/styles/tokens.css'), 'utf8');

/** 忽略大小写与空白差异、引号差异（Prettier 会统一十六进制颜色、引号与逗号空格） */
const normalize = (value: string) => value.replace(/\s+/g, '').replaceAll('"', "'").toLowerCase();

function normalizeAll(vars: Record<string, string>) {
  return Object.fromEntries(Object.entries(vars).map(([key, value]) => [key, normalize(value)]));
}

function readBlock(selector: string) {
  const start = tokensCss.indexOf(`${selector} {`);
  const end = tokensCss.indexOf('}', start);
  if (start < 0 || end < start) throw new Error(`missing block ${selector}`);
  const body = tokensCss.slice(start + selector.length + 2, end);
  const vars: Record<string, string> = {};
  for (const declaration of body.split(';')) {
    const [name, ...rest] = declaration.split(':');
    if (name?.trim().startsWith('--')) vars[name.trim()] = normalize(rest.join(':'));
  }
  return vars;
}

describe('design tokens', () => {
  it('keeps tokens.css :root in sync with theme.ts', () => {
    expect(readBlock(':root')).toEqual(normalizeAll(rootCssVars));
  });

  it('keeps tokens.css .immersive in sync with theme.ts', () => {
    expect(readBlock('.immersive')).toEqual(normalizeAll(immersiveCssVars));
  });

  it('feeds antd with the same accent and radius', () => {
    expect(lightTheme.token?.colorPrimary).toBe(rootCssVars['--accent']);
    expect(lightTheme.token?.borderRadius).toBe(4);
    expect(lightTheme.token?.borderRadiusLG).toBe(8);
    expect(lightTheme.token?.controlHeight).toBe(40);
    expect(lightTheme.components?.Input?.controlHeight).toBe(42);
    expect(lightTheme.components?.Menu?.itemSelectedBg).toBe(rootCssVars['--accent-soft']);
    expect(lightTheme.components?.Menu?.itemSelectedColor).toBe(rootCssVars['--accent']);
    expect(lightTheme.components?.Table?.headerBg).toBe(rootCssVars['--elevated']);
  });
});
