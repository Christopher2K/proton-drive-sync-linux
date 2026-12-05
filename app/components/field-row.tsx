import { spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, TextStyle, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Label/value row properties. */
export type FieldRowProps = Omit<ViewProps, "style" | "children"> & {
  /** Field name. */
  label: string;
  /** Field value. */
  value: string;
  /** Native label styles applied after the row defaults. */
  labelStyle?: StyleProp<TextStyle>;
  /** Native value styles applied after the row defaults. */
  valueStyle?: StyleProp<TextStyle>;
  /** Native styles applied after the row defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Read-only label/value row separated by the shell's border token. */
export const FieldRow = (props: FieldRowProps) => {
  const [field, rest] = split(props, [
    "label",
    "value",
    "labelStyle",
    "valueStyle",
    "style",
  ]);

  return (
    <View
      {...rest}
      style={[
        {
          flexDirection: "row",
          alignItems: "flex-start",
          justifyContent: "space-between",
          gap: spacing.md,
          paddingVertical: spacing.xs,
          borderBottomWidth: 1,
          borderStyle: "solid",
          borderColor: token("border"),
        },
        field.style,
      ]}
    >
      <Typography variant="body" tone="muted" style={field.labelStyle}>
        {field.label}
      </Typography>
      <Typography
        variant="body"
        style={[{ flexShrink: 1, textAlign: "right" }, field.valueStyle]}
      >
        {field.value}
      </Typography>
    </View>
  );
};
