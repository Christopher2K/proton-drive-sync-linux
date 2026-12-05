import { radii, spacing } from "@app/styles/theme";
import { split, type Tokens, token, View } from "nsh";
import type { StyleProp, TextStyle, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Semantic pill treatment. */
export type PillTone = "neutral" | "accent" | "success" | "warning" | "danger";

type ToneColor = Exclude<keyof Tokens, "radius">;

type PillPalette = {
  background: ToneColor;
  foreground: ToneColor;
};

const tonePalette: Record<PillTone, PillPalette> = {
  neutral: { background: "inset", foreground: "muted-foreground" },
  accent: { background: "accent", foreground: "primary" },
  success: { background: "success-soft", foreground: "success" },
  warning: { background: "warning-soft", foreground: "warning" },
  danger: { background: "danger-soft", foreground: "destructive" },
};

/** Compact status pill properties. */
export type PillProps = Omit<ViewProps, "style" | "children"> & {
  /** Short status text. */
  label: string;
  /** Semantic treatment; defaults to neutral. */
  tone?: PillTone;
  /** Native text styles applied after the pill label defaults. */
  labelStyle?: StyleProp<TextStyle>;
  /** Native styles applied after the pill defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Rounded, compact status label using the shell's semantic tones. */
export const Pill = (props: PillProps) => {
  const [pill, rest] = split(props, ["label", "tone", "labelStyle", "style"]);
  const palette = () => tonePalette[pill.tone ?? "neutral"];

  return (
    <View
      {...rest}
      style={[
        {
          alignSelf: "flex-start",
          flexDirection: "row",
          alignItems: "center",
          paddingHorizontal: spacing.xs,
          paddingVertical: 2,
          borderRadius: radii.pill,
          backgroundColor: token(palette().background),
        },
        pill.style,
      ]}
    >
      <Typography
        variant="caption"
        weight="semibold"
        style={[{ color: token(palette().foreground) }, pill.labelStyle]}
      >
        {pill.label}
      </Typography>
    </View>
  );
};
