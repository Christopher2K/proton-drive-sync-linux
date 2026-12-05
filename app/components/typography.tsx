import { fontSizes, fontWeights, lineHeights } from "@app/styles/theme";
import { split, Text, token } from "nsh";
import type { StyleProp, TextProps, TextStyle } from "nsh/types";

/** Semantic text role. */
export type TypographyVariant =
  | "display"
  | "title"
  | "heading"
  | "body"
  | "label"
  | "caption"
  | "overline";

/** Semantic text color role. */
export type TypographyTone =
  | "default"
  | "muted"
  | "faint"
  | "accent"
  | "success"
  | "warning"
  | "danger";

/** Semantic font weight role. */
export type TypographyWeight = keyof typeof fontWeights;

const toneTokens = {
  default: "foreground",
  muted: "muted-foreground",
  faint: "faint",
  accent: "primary",
  success: "success",
  warning: "warning",
  danger: "destructive",
} as const;

const variantStyles: Record<TypographyVariant, TextStyle> = {
  display: {
    fontSize: fontSizes[24],
    fontWeight: fontWeights.semibold,
    lineHeight: fontSizes[24] * lineHeights.tight,
    letterSpacing: -0.6,
  },
  title: {
    fontSize: fontSizes[20],
    fontWeight: fontWeights.semibold,
    lineHeight: fontSizes[20] * lineHeights.tight,
    letterSpacing: -0.4,
  },
  heading: {
    fontSize: fontSizes[16],
    fontWeight: fontWeights.semibold,
    lineHeight: fontSizes[16] * lineHeights.tight,
  },
  body: {
    fontSize: fontSizes[13],
    fontWeight: fontWeights.regular,
    lineHeight: fontSizes[13] * lineHeights.body,
  },
  label: {
    fontSize: fontSizes[12],
    fontWeight: fontWeights.medium,
    lineHeight: fontSizes[12] * lineHeights.body,
  },
  caption: {
    fontSize: fontSizes[11],
    fontWeight: fontWeights.regular,
    lineHeight: fontSizes[11] * lineHeights.caption,
  },
  overline: {
    fontSize: fontSizes[10],
    fontWeight: fontWeights.semibold,
    lineHeight: fontSizes[10] * lineHeights.body,
    letterSpacing: 0.8,
    textTransform: "uppercase",
  },
};

/** Text using the shell's semantic type and color roles. */
export type TypographyProps = Omit<TextProps, "style"> & {
  /** Semantic text role; defaults to body copy. */
  variant?: TypographyVariant;
  /** Semantic color; defaults to the role's foreground. */
  tone?: TypographyTone;
  /** Font weight overriding the role's default. */
  weight?: TypographyWeight;
  /** Native text styles, applied after the semantic role. */
  style?: StyleProp<TextStyle>;
};

/** Text renderer shared by the shell's screens and components. */
export const Typography = (props: TypographyProps) => {
  const [typography, rest] = split(props, [
    "variant",
    "tone",
    "weight",
    "style",
  ]);

  return (
    <Text
      {...rest}
      allowFontScaling={rest.allowFontScaling ?? false}
      style={[
        variantStyles[typography.variant ?? "body"],
        {
          color: token(toneTokens[typography.tone ?? "default"]),
        },
        typography.weight && {
          fontWeight: fontWeights[typography.weight],
        },
        typography.style,
      ]}
    >
      {props.children}
    </Text>
  );
};
