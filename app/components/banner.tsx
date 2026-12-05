import { radii, spacing } from "@app/styles/theme";
import { split, type Tokens, token, View } from "nsh";
import type { StyleProp, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Semantic banner treatment. */
export type BannerTone = "info" | "success" | "warning" | "danger";

type ToneColor = Exclude<keyof Tokens, "radius">;

type BannerPalette = {
  background: ToneColor;
  border: ToneColor;
  title: ToneColor;
};

const tonePalette: Record<BannerTone, BannerPalette> = {
  info: { background: "inset", border: "border", title: "foreground" },
  success: {
    background: "success-soft",
    border: "success",
    title: "success",
  },
  warning: {
    background: "warning-soft",
    border: "warning",
    title: "warning",
  },
  danger: {
    background: "danger-soft",
    border: "destructive",
    title: "destructive",
  },
};

/** Inline notice properties. */
export type BannerProps = Omit<ViewProps, "style" | "children"> & {
  /** Semantic treatment; defaults to informational. */
  tone?: BannerTone;
  /** Optional short heading. */
  title?: string;
  /** Optional supporting copy. */
  message?: string;
  /** Trailing controls or additional content. */
  children?: ViewProps["children"];
  /** Native styles applied after the banner defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Bordered inline notice using the shell's semantic tones. */
export const Banner = (props: BannerProps) => {
  const [banner, rest] = split(props, [
    "tone",
    "title",
    "message",
    "children",
    "style",
  ]);
  const palette = () => tonePalette[banner.tone ?? "info"];

  return (
    <View
      {...rest}
      style={[
        {
          minWidth: 0,
          gap: spacing.xxs,
          padding: spacing.sm,
          borderWidth: 1,
          borderStyle: "solid",
          borderColor: token(palette().border),
          borderRadius: radii[10],
          backgroundColor: token(palette().background),
        },
        banner.style,
      ]}
    >
      <If when={banner.title}>
        <Typography
          variant="label"
          weight="semibold"
          style={{ color: token(palette().title) }}
        >
          {banner.title}
        </Typography>
      </If>
      <If when={banner.message}>
        <Typography variant="caption" tone="muted">
          {banner.message}
        </Typography>
      </If>
      {banner.children}
    </View>
  );
};
