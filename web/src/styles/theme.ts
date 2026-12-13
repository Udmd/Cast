import { theme as antdTheme, type ThemeConfig } from 'antd';

/**
 * 设计令牌的唯一来源。tokens.css 中的 CSS 变量与这里一一对应，
 * 由 theme.test.ts 校验两者保持一致；antd 主题也从这里读取。
 */
export const lightColors = {
  canvas: '#F3F5F9',
  surface: '#FFFFFF',
  elevated: '#F0F2F6',
  border: '#E3E6EC',
  'border-strong': '#C4CAD4',
  text: '#1D2129',
  'text-2': '#4E5969',
  'text-3': '#6B7685',
  accent: '#0A64E8',
  'accent-hover': '#0856C4',
  'accent-soft': '#E6F0FF',
  navy: '#12233D',
  danger: '#D93A40',
  success: '#139A5B',
  warning: '#F0B429',
} as const;

/** 沉浸式深色（公开分享页） */
export const darkColors = {
  canvas: '#1F2126',
  surface: '#2A2D34',
  elevated: '#353941',
  border: '#3D414A',
  'border-strong': '#585D69',
  text: '#ECEFF3',
  'text-2': '#B4BBC6',
  'text-3': '#9AA2AE',
  accent: '#4D94FF',
  'accent-hover': '#3D84F0',
  'accent-soft': '#1D3560',
  success: '#2FC77F',
} as const;

export const radii = {
  sm: 4,
  md: 6,
  lg: 8,
  xl: 12,
  pill: 999,
} as const;

export const shadows = {
  card: '0 8px 30px #12233D0F',
  hover: '0 12px 30px #12233D1A',
  popover: '0 18px 50px #12233D24',
  menu: '0 8px 28px #0000002E',
  primary: '0 14px 30px #0A64E859',
} as const;

export const fontFamily = '"Segoe UI","PingFang SC","Microsoft YaHei",system-ui,sans-serif';

export const accentGradient = 'linear-gradient(135deg,#4D94FF,#0A64E8)';

/** 浅色主题下 :root 应声明的全部 CSS 变量 */
export const rootCssVars: Record<string, string> = {
  ...prefixed(lightColors),
  '--radius-sm': `${radii.sm}px`,
  '--radius-md': `${radii.md}px`,
  '--radius-lg': `${radii.lg}px`,
  '--radius-xl': `${radii.xl}px`,
  '--radius-pill': `${radii.pill}px`,
  '--shadow-card': shadows.card,
  '--shadow-hover': shadows.hover,
  '--shadow-popover': shadows.popover,
  '--shadow-menu': shadows.menu,
  '--shadow-primary': shadows.primary,
  '--accent-gradient': accentGradient,
  '--font': fontFamily,
};

/** .immersive 应声明的 CSS 变量 */
export const immersiveCssVars: Record<string, string> = prefixed(darkColors);

function prefixed(colors: Record<string, string>) {
  return Object.fromEntries(Object.entries(colors).map(([key, value]) => [`--${key}`, value]));
}

const sharedToken = {
  colorPrimary: lightColors.accent,
  colorInfo: lightColors.accent,
  colorError: lightColors.danger,
  colorSuccess: lightColors.success,
  colorWarning: lightColors.warning,
  colorLink: lightColors.accent,
  borderRadius: radii.sm,
  borderRadiusSM: radii.sm,
  borderRadiusLG: radii.lg,
  controlHeight: 40,
  fontFamily,
  fontSize: 14,
  fontWeightStrong: 600,
};

export const lightTheme: ThemeConfig = {
  token: {
    ...sharedToken,
    colorText: lightColors.text,
    colorTextSecondary: lightColors['text-2'],
    colorTextTertiary: lightColors['text-3'],
    colorBorder: lightColors.border,
    colorBorderSecondary: lightColors.border,
    colorBgLayout: lightColors.canvas,
    colorBgContainer: lightColors.surface,
    colorBgElevated: lightColors.surface,
    colorFillTertiary: lightColors.elevated,
    boxShadowSecondary: shadows.menu,
  },
  components: {
    // 常规按钮用轻阴影；shadows.primary 只用于登录、公开下载等主 CTA（见页面 CSS）
    Button: { primaryShadow: '0 2px 6px #0A64E82E', fontWeight: 600 },
    Input: { controlHeight: 42 },
    InputNumber: { controlHeight: 42 },
    Table: {
      headerBg: lightColors.elevated,
      headerColor: lightColors['text-2'],
      rowHoverBg: '#F7F9FC',
    },
    Menu: {
      itemSelectedBg: lightColors['accent-soft'],
      itemSelectedColor: lightColors.accent,
      itemColor: lightColors['text-2'],
      itemHoverBg: lightColors.elevated,
      itemBorderRadius: radii.md,
      activeBarBorderWidth: 0,
    },
    Card: { borderRadiusLG: radii.xl },
    Modal: { borderRadiusLG: radii.lg },
    Dropdown: { borderRadiusLG: radii.lg },
  },
};

export const darkTheme: ThemeConfig = {
  algorithm: antdTheme.darkAlgorithm,
  token: {
    ...sharedToken,
    colorPrimary: darkColors.accent,
    colorInfo: darkColors.accent,
    colorLink: darkColors.accent,
    colorSuccess: darkColors.success,
    colorText: darkColors.text,
    colorTextSecondary: darkColors['text-2'],
    colorTextTertiary: darkColors['text-3'],
    colorBorder: darkColors.border,
    colorBgLayout: darkColors.canvas,
    colorBgContainer: darkColors.surface,
    colorBgElevated: darkColors.elevated,
  },
  components: {
    Input: { controlHeight: 42 },
    Button: { fontWeight: 600 },
  },
};
