import { spacing } from "@app/styles/theme";
import { split, View } from "nsh";
import type { JSX, StyleProp, ViewProps, ViewStyle } from "nsh/types";
import { Typography } from "./typography";

/** Empty state properties. */
export type EmptyStateProps = Omit<ViewProps, "style" | "children"> & {
  /** Short empty-state heading. */
  title: string;
  /** Optional supporting copy. */
  description?: string;
  /** Optional primary action below the copy. */
  action?: JSX.Element;
  /** Additional content below the copy. */
  children?: ViewProps["children"];
  /** Native styles applied after the empty-state defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Centered empty-state message shared by the shell's lists and pages. */
export const EmptyState = (props: EmptyStateProps) => {
  const [empty, rest] = split(props, [
    "title",
    "description",
    "action",
    "children",
    "style",
  ]);

  return (
    <View
      {...rest}
      style={[
        {
          alignItems: "center",
          justifyContent: "center",
          gap: spacing.xs,
          paddingVertical: 48,
          paddingHorizontal: spacing.xl,
        },
        empty.style,
      ]}
    >
      <Typography variant="heading" style={{ textAlign: "center" }}>
        {empty.title}
      </Typography>
      <If when={empty.description}>
        <Typography variant="body" tone="muted" style={{ textAlign: "center" }}>
          {empty.description}
        </Typography>
      </If>
      {empty.action}
      {empty.children}
    </View>
  );
};
