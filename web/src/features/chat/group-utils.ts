export interface ParsedMemberIds {
  ids: number[];
  invalid: string[];
}

/**
 * 解析逗号/空格/换行分隔的 UID 文本：
 * - 去重并保持输入顺序；
 * - 去掉自己（selfId）；
 * - 非正整数记入 invalid。
 */
export function parseMemberIds(text: string, selfId?: number): ParsedMemberIds {
  const ids: number[] = [];
  const invalid: string[] = [];
  const seen = new Set<number>();
  for (const token of text.split(/[\s,，;；]+/)) {
    const trimmed = token.trim();
    if (!trimmed) continue;
    if (!/^[1-9]\d{0,15}$/.test(trimmed)) {
      invalid.push(trimmed);
      continue;
    }
    const id = Number(trimmed);
    if (!Number.isSafeInteger(id) || id === selfId || seen.has(id)) continue;
    seen.add(id);
    ids.push(id);
  }
  return { ids, invalid };
}
