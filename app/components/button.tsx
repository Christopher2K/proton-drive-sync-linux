import { radii, spacing } from "@app/styles/theme";
import { split, type Tokens, token } from "nsh";
import {
  Button as NativeButton,
  type ButtonProps as NativeButtonProps,
} from "nsh/base";
import type { StyleProp, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Visual button treatment. */
export type ButtonTone = "primary" | "secondary" | "ghost" | "danger";

/** Button dimensions. */
export type ButtonSize = "sm" | "md";

type ToneColor = Exclude<keyof Tokens, "radius"> | "transparent";

type TonePalette = {
  background: ToneColor;
  border: ToneColor;
  foreground: ToneColor;
  hoverBackground: ToneColor;
};

const tonePalette: Record<ButtonTone, TonePalette> = {
  primary: {
    background: "primary",
    border: "primary",
    foreground: "primary-foreground",
    hoverBackground: "primary-hover",
  },
  secondary: {
    background: "card",
    border: "border-strong",
    foreground: "foreground",
    hoverBackground: "accent",
  },
  ghost: {
    background: "transparent",
    border: "transparent",
    foreground: "muted-foreground",
    hoverBackground: "accent",
  },
  danger: {
    background: "destructive",
    border: "destructive",
    foreground: "destructive-foreground",
    hoverBackground: "destructive",
  },
};

const sizeStyles: Record<ButtonSize, ViewStyle> = {
  sm: { height: 32, paddingHorizontal: spacing.sm },
  md: { height: 40, paddingHorizontal: spacing.md },
};

const color = (name: ToneColor) =>
  name === "transparent" ? "transparent" : token(name);

/** Shared action button properties. */
export type ButtonProps = Omit<NativeButtonProps, "style" | "children"> & {
  /** Visual treatment; defaults to primary. */
  tone?: ButtonTone;
  /** Control height; defaults to medium. */
  size?: ButtonSize;
  /** Visible action label. */
  label?: string;
  /** Native styles applied after the variant. */
  style?: StyleProp<ViewStyle>;
  /** Optional custom content after the label. */
  children?: NativeButtonProps["children"];
};

/** Themed press target sharing the shell's semantic colors and focus ring. */
export const Button = (props: ButtonProps) => {
  const [button, rest] = split(props, [
    "tone",
    "size",
    "label",
    "children",
    "style",
    "hoverStyle",
    "activeStyle",
    "focusVisibleStyle",
    "disabledStyle",
    "selectedStyle",
  ]);
  const palette = () => tonePalette[button.tone ?? "primary"];

  return (
    <NativeButton
      {...rest}
      style={[
        {
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "center",
          gap: spacing.xs,
          borderWidth: 1,
          borderStyle: "solid",
          borderRadius: radii[8],
          backgroundColor: color(palette().background),
          borderColor: color(palette().border),
          cursor: "pointer",
        },
        sizeStyles[button.size ?? "md"],
        button.style,
      ]}
      hoverStyle={[
        {
          backgroundColor: color(palette().hoverBackground),
        },
        button.hoverStyle,
      ]}
      activeStyle={[{ opacity: 0.86 }, button.activeStyle]}
      focusVisibleStyle={[
        {
          outlineWidth: 2,
          outlineStyle: "solid",
          outlineColor: token("ring"),
          outlineOffset: 2,
        },
        button.focusVisibleStyle,
      ]}
      disabledStyle={[
        { opacity: 0.5, cursor: "not-allowed" },
        button.disabledStyle,
      ]}
      selectedStyle={button.selectedStyle}
    >
      {button.label && (
        <Typography
          variant="body"
          weight="semibold"
          style={{
            color: color(palette().foreground),
            fontSize: button.size === "sm" ? 12 : 13,
          }}
        >
          {button.label}
        </Typography>
      )}
      {button.children}
    </NativeButton>
  );
};
