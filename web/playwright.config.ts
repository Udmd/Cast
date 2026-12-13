import { defineConfig, devices } from '@playwright/test';

/**
 * 端到端测试对接真实后端（不 mock）：经 Vite 开发服务器代理到 Logic 9101 / Comet 9200。
 * 先执行 ./scripts/start_all.sh，再 pnpm test:e2e；5173 已有开发服务器时直接复用。
 *   E2E_BASE_URL=http://127.0.0.1:5173 pnpm test:e2e
 */
const baseURL = process.env.E2E_BASE_URL ?? 'http://127.0.0.1:5173';

export default defineConfig({
  testDir: './tests/e2e',
  workers: 1,
  timeout: 180_000,
  expect: { timeout: 15_000 },
  reporter: [['list']],
  use: {
    baseURL,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
  },
  webServer: {
    command: 'pnpm dev --port 5173 --strictPort',
    url: baseURL,
    reuseExistingServer: true,
    timeout: 60_000,
  },
  projects: [{ name: 'desktop', use: { ...devices['Desktop Chrome'] } }],
});
