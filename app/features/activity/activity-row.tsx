import { Pill, type PillTone } from "@app/components/pill";
import { Typography } from "@app/components/typography";
import {
  activityKindTone,
  formatActivityKind,
  formatClockTime,
  type VisualTone,
} from "@app/store/selectors";
import type { ActivityItem } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { token, View } from "nsh";

const pillTones: Record<VisualTone, PillTone> = {
  faint: "neutral",
  muted: "neutral",
  accent: "accent",
  success: "success",
  warning: "warning",
  danger: "danger",
};

/** Maps the shared visual tone to the pill's semantic treatment. */
export const activityPillTone = (tone: VisualTone): PillTone => pillTones[tone];

/** One activity row properties. */
export type ActivityRowProps = {
  /** Row content, kept as an accessor so a recycled row can follow its item. */
  item: () => ActivityItem;
};

/** One activity row: wall-clock time, kind pill, and path. */
export const ActivityRow = (props: ActivityRowProps) => (
  <View
    style={{
      flexDirection: "row",
      alignItems: "center",
      gap: spacing.sm,
      paddingVertical: spacing.xs,
      borderBottomWidth: 1,
      borderStyle: "solid",
      borderColor: token("border"),
    }}
  >
    <Typography variant="caption" tone="faint" style={{ width: 64 }}>
      {formatClockTime(props.item().atUnix)}
    </Typography>
    <Pill
      label={formatActivityKind(props.item().kind)}
      tone={activityPillTone(activityKindTone(props.item().kind))}
    />
    <Typography
      variant="body"
      style={{ flex: 1, minWidth: 0, numberOfLines: 1 }}
    >
      {props.item().path}
    </Typography>
  </View>
);
