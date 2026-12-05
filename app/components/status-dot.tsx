import { radii, spacing } from "@app/styles/theme";
import { split, type Tokens, token, View } from "nsh";
import type { StyleProp, TextStyle, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Semantic status dot treatment. */
export type StatusDotTone =
  | "accent"
  | "muted"
  | "success"
  | "warning"
  | "danger";

const toneTokens = {
  accent: "primary",
  muted: "faint",
  success: "success",
  warning: "warning",
  danger: "destructive",
} as const satisfies Record<StatusDotTone, Exclude<keyof Tokens, "radius">>;

/** Status dot with a text equivalent properties. */
export type StatusDotProps = Omit<ViewProps, "style" | "children"> & {
  /** Text equivalent for the status. */
  label: string;
  /** Semantic dot/text color; defaults to accent. */
  tone?: StatusDotTone;
  /** Native label styles applied after the dot defaults. */
  labelStyle?: StyleProp<TextStyle>;
  /** Native styles applied after the dot defaults. */
  style?: StyleProp<ViewStyle>;
};

/** A small colored dot paired with readable status text. */
export const StatusDot = (props: StatusDotProps) => {
  const [status, rest] = split(props, ["label", "tone", "labelStyle", "style"]);
  const color = () => token(toneTokens[status.tone ?? "accent"]);

  return (
    <View
      {...rest}
      style={[
        {
          flexDirection: "row",
          alignItems: "center",
          gap: spacing.xs,
        },
        status.style,
      ]}
    >
      <View
        accessibilityElementsHidden
        style={{
          width: 7,
          height: 7,
          borderRadius: radii.pill,
          backgroundColor: color(),
        }}
      />
      <Typography
        variant="body"
        style={[{ color: color() }, status.labelStyle]}
      >
        {status.label}
      </Typography>
    </View>
  );
};
