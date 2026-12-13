import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';

// 开发时 Logic HTTP 与 Comet WebSocket 都经 Vite 代理，前端只使用同源相对路径
const logic = process.env.ZVCAST_LOGIC ?? 'http://127.0.0.1:9101';
const comet = process.env.ZVCAST_COMET ?? 'ws://127.0.0.1:9200';

export default defineConfig({
  plugins: [react()],
  test: {
    environment: 'jsdom',
    setupFiles: './src/test/setup.ts',
    include: ['src/**/*.test.ts', 'src/**/*.test.tsx'],
  },
  server: {
    port: 5173,
    proxy: {
      '/api': { target: logic, changeOrigin: true },
      '/health': { target: logic, changeOrigin: true },
      '/ws': { target: comet, ws: true, changeOrigin: true },
    },
  },
  preview: {
    port: 4173,
  },
  build: {
    // antd 本身压缩后约 600 KB，单独成块并按需缓存
    chunkSizeWarningLimit: 900,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (!id.includes('node_modules')) return undefined;
          if (/[\\/]node_modules[\\/](antd|@ant-design|rc-[^\\/]+|@rc-component)[\\/]/.test(id)) {
            return 'vendor-antd';
          }
          if (
            /[\\/]node_modules[\\/](react|react-dom|react-router|react-router-dom|scheduler)[\\/]/.test(
              id,
            )
          ) {
            return 'vendor-react';
          }
          return 'vendor';
        },
      },
    },
  },
});
