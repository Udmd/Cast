import { randomBytes } from 'node:crypto';
import { expect, test, type Browser, type Page } from '@playwright/test';

/**
 * 真实后端全流程（基础版：只有单聊）：
 * 注册两个新用户 → A 发起私聊并发送（ACK 后显示序号）→ B 实时收到提醒与未读数
 * → B 打开会话（未读清零）并回复，A 实时收到 → 刷新后从历史恢复 → 退出登录 → token 失效跳转登录页
 */

test.describe.configure({ mode: 'serial' });

const suffix = `${Date.now().toString(36)}${randomBytes(2).toString('hex')}`;
const password = 'secret123';

interface Account {
  account: string;
  name: string;
}

const userA: Account = { account: `e2ea_${suffix}`, name: `甲${suffix}` };
const userB: Account = { account: `e2eb_${suffix}`, name: `乙${suffix}` };

async function register(browser: Browser, user: Account) {
  const page = await (await browser.newContext()).newPage();
  await page.goto('/register');
  await page.getByLabel('账号').fill(user.account);
  await page.getByLabel('昵称（可选）').fill(user.name);
  await page.getByLabel('密码', { exact: true }).fill(password);
  await page.getByLabel('确认密码').fill(password);
  await page.getByRole('button', { name: '注册并登录' }).click();
  await expect(page).toHaveURL(/\/chat$/);
  await expect(page.getByLabel('连接状态：已连接')).toBeVisible();
  return page;
}

async function uidOf(page: Page) {
  return page.evaluate(() => {
    const raw = localStorage.getItem('zvcast-session');
    return Number(JSON.parse(raw ?? '{}').state?.session?.userId);
  });
}

function messages(page: Page) {
  return page.getByRole('log', { name: '消息列表' }).getByTestId('message');
}

/** 通过消息页右上角按钮发起私聊（不手动输入地址） */
async function startChat(page: Page, peerId: number) {
  await page.getByRole('button', { name: '新建会话' }).click();
  const dialog = page.getByRole('dialog', { name: '发起私聊' });
  await dialog.getByLabel('对方用户 ID').fill(String(peerId));
  await dialog.getByRole('button', { name: '开始聊天' }).click();
  await expect(dialog).toBeHidden();
}

function conversation(page: Page, name: string) {
  return page.getByTestId('conversation').filter({ hasText: name });
}

async function send(page: Page, text: string) {
  await page.getByLabel('消息内容').fill(text);
  await page.getByLabel('消息内容').press('Enter');
}

test('single chat against the real backend', async ({ browser }) => {
  const a = await register(browser, userA);
  const b = await register(browser, userB);
  const uidA = await uidOf(a);
  const uidB = await uidOf(b);
  expect(uidA).toBeGreaterThan(0);
  expect(uidB).toBeGreaterThan(0);

  /* ---------- A 发送，ACK 后显示序号 ---------- */
  await startChat(a, uidB);
  await expect(a).toHaveURL(new RegExp(`/chat/user/${uidB}$`));
  await expect(a.getByText('还没有消息')).toBeVisible();

  const hello = `你好 ${suffix}`;
  await send(a, hello);
  const sent = messages(a).filter({ hasText: hello });
  await expect(sent).toHaveAttribute('data-status', 'sent');
  await expect(sent.locator('.msg-bubble')).toHaveAttribute('title', /#1$/);

  /* ---------- B 实时收到：右上角提醒 ---------- */
  const toast = b
    .locator('.ant-notification-notice')
    .filter({ hasText: `用户 ${uidA} 发来新消息` });
  await expect(toast).toContainText(hello);

  /* ---------- 未读数：落盘是异步的，刷新直到列表显示 1 条未读 ---------- */
  const entryOnB = conversation(b, `用户 ${uidA}`);
  const badgeOnB = entryOnB.locator('.ant-badge-count');
  await expect(async () => {
    await b.reload();
    await expect(badgeOnB).toHaveText('1', { timeout: 2_000 });
  }).toPass({ timeout: 30_000 });

  // 打开会话：看到历史消息，当前会话不显示未读
  await entryOnB.click();
  await expect(b).toHaveURL(new RegExp(`/chat/user/${uidA}$`));
  await expect(messages(b).filter({ hasText: hello })).toBeVisible();
  await expect(badgeOnB).toHaveCount(0);

  /* ---------- B 回复，A 正在查看该会话：实时上屏且不弹提醒 ---------- */
  const reply = `收到 ${suffix}`;
  await send(b, reply);
  await expect(messages(b).filter({ hasText: reply })).toHaveAttribute('data-status', 'sent');
  await expect(messages(a).filter({ hasText: reply })).toBeVisible();
  await expect(a.locator('.ant-notification-notice')).toHaveCount(0);

  /* ---------- 刷新后从历史接口恢复，顺序不变 ---------- */
  await a.reload();
  await expect(messages(a)).toHaveCount(2);
  await expect(messages(a).nth(0)).toContainText(hello);
  await expect(messages(a).nth(1)).toContainText(reply);
  await expect(conversation(a, `用户 ${uidB}`)).toBeVisible();

  // 已读已上报：B 回到列表（不选中会话）后该会话无未读
  await expect(async () => {
    await b.goto('/chat');
    await expect(entryOnB).toBeVisible({ timeout: 2_000 });
    await expect(badgeOnB).toHaveCount(0, { timeout: 2_000 });
  }).toPass({ timeout: 30_000 });

  /* ---------- 退出与失效 ---------- */
  await b.getByLabel('账号菜单').click();
  await b.getByRole('button', { name: '退出登录' }).click();
  await expect(b).toHaveURL(/\/login$/);

  await a.evaluate(() => {
    const raw = JSON.parse(localStorage.getItem('zvcast-session') ?? '{}');
    raw.state.session.token = 'expired-token';
    localStorage.setItem('zvcast-session', JSON.stringify(raw));
  });
  await a.goto(`/chat/user/${uidB}`);
  await expect(a).toHaveURL(new RegExp(`/login\\?redirect=%2Fchat%2Fuser%2F${uidB}$`));
});
