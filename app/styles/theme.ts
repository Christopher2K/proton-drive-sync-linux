/** Shared window and page geometry. */
export const layout = {
  sidebarWidth: 232,
  pagePadding: 28,
  contentMaxWidth: 820,
  splashDisclosureMaxWidth: 420,
  failureCardWidth: 520,
  loginCardWidth: 460,
  authCardPadding: 24,
} as const;

/** Layout spacing in points. */
export const spacing = {
  xxs: 4,
  xs: 8,
  sm: 12,
  md: 16,
  lg: 20,
  xl: 24,
  xxl: 32,
  xxxl: 40,
} as const;

/** Corner radii in points. */
export const radii = {
  8: 8,
  10: 10,
  12: 12,
  14: 14,
  16: 16,
  pill: 999,
} as const;

/** Font sizes in points. */
export const fontSizes = {
  10: 10,
  11: 11,
  12: 12,
  13: 13,
  14: 14,
  16: 16,
  20: 20,
  24: 24,
} as const;

/** Font weights used by the shell. */
export const fontWeights = {
  regular: 400,
  medium: 500,
  semibold: 600,
} as const;

/** Line-height multiples of the font size. */
export const lineHeights = {
  tight: 1.2,
  body: 1.45,
  caption: 1.35,
} as const;
