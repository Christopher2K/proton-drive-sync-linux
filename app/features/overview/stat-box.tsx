import { Typography } from "@app/components/typography";
import { radii, spacing } from "@app/styles/theme";
import { token, View } from "nsh";
import type { OverviewStat } from "./view";

/** One inset stat tile properties. */
export type StatBoxProps = {
  /** The stat to show. */
  stat: OverviewStat;
};

/** Inset stat tile with its value above its label. */
export const StatBox = (props: StatBoxProps) => (
  <View
    style={{
      flex: 1,
      minWidth: 0,
      gap: spacing.xxs,
      padding: spacing.sm,
      borderRadius: radii[10],
      backgroundColor: token("inset"),
    }}
  >
    <Typography variant="title" tone={props.stat.tone}>
      {props.stat.value}
    </Typography>
    <Typography variant="caption" tone="muted">
      {props.stat.label}
    </Typography>
  </View>
);
