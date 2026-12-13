/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_APP_NAME?: string;
  /** Logic HTTP 根地址；未设置 = 当前主机:9101，空串 = 同源 */
  readonly VITE_LOGIC_BASE_URL?: string;
  /** Comet WebSocket 地址；未设置 = 当前主机:9200/ws，空串 = 同源 /ws，也可写 /path 或完整 ws(s):// */
  readonly VITE_COMET_WS_URL?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
