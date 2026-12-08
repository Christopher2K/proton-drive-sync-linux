import type { TypographyTone } from "@app/components/typography";
import {
  type AttentionView,
  accountLabel,
  attention,
  type Badge,
  badge,
  headline,
  type PauseView,
  pause,
  recentActivity,
  visualTone,
} from "@app/store/selectors";
import type { ActivityItem, AppState } from "@app/store/types";
import { decimalToBigInt, formatCount } from "@app/utils/format";

/** One stat tile in the Overview card. */
export type OverviewStat = {
  /** Stat name. */
  label: string;

  /** Formatted value. */
  value: string;

  /** Semantic value color. */
  tone: TypographyTone;
};

/** Everything the Overview page renders from pure state. */
export type OverviewView = {
  /** Honest headline; before a status it waits rather than claiming up to date. */
  headline: string;

  /** Signed-in account or a placeholder. */
  account: string;

  /** Shared status badge. */
  badge: Badge;

  /** Pause/resume control. */
  pause: PauseView;

  /** Whether an engine status has arrived. */
  hasStatus: boolean;

  /** Whether the delete guard paused syncing. */
  guardPaused: boolean;

  /** The four summary stats; empty before a status. */
  stats: readonly OverviewStat[];

  /** Conflicts and failed uploads. */
  attention: AttentionView;

  /** Whether the attention card should show. */
  hasAttention: boolean;

  /** Dirty upload paths with per-item actions. */
  pending: readonly string[];

  /** The newest activity rows, capped for the Overview card. */
  recent: readonly ActivityItem[];
};

const isPositive = (value: string): boolean =>
  (decimalToBigInt(value) ?? 0n) > 0n;

const sumCounts = (left: string, right: string): string => {
  const a = decimalToBigInt(left);
  const b = decimalToBigInt(right);
  return a === null || b === null ? "0" : (a + b).toString();
};

/** Derives the Overview page from pure state. */
export const overviewView = (state: AppState): OverviewView => {
  const status = state.engine.status;
  const attentionView = attention(state);
  const needsAttention =
    status === null
      ? "0"
      : sumCounts(status.conflictedNodes, status.erroredNodes);

  return {
    headline: headline(state),
    account: accountLabel(state),
    badge: badge(state),
    pause: pause(state),
    hasStatus: status !== null,
    guardPaused: status?.state === "guard-paused",
    stats:
      status === null
        ? []
        : [
            {
              label: "Synced items",
              value: formatCount(status.syncedNodes),
              tone: visualTone.success,
            },
            {
              label: "Pending uploads",
              value: formatCount(status.dirtyNodes),
              tone: isPositive(status.dirtyNodes)
                ? visualTone.accent
                : "default",
            },
            {
              label: "Deletes queued",
              value: formatCount(status.queuedTombstones),
              tone: isPositive(status.queuedTombstones)
                ? visualTone.warning
                : "default",
            },
            {
              label: "Needs attention",
              value: formatCount(needsAttention),
              tone: isPositive(needsAttention) ? visualTone.danger : "default",
            },
          ],
    attention: attentionView,
    hasAttention: attentionView.count > 0,
    pending: state.inbox.pending,
    recent: recentActivity(state, 7),
  };
};
