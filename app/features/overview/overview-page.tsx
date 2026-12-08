import { Banner } from "@app/components/banner";
import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { EmptyState } from "@app/components/empty-state";
import { Page } from "@app/components/page";
import { Pill } from "@app/components/pill";
import { Typography } from "@app/components/typography";
import {
  ActivityRow,
  activityPillTone,
} from "@app/features/activity/activity-row";
import { pauseAction } from "@app/store/selectors";
import type { AppState } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { computed, View } from "nsh";
import { PendingUploadsCard } from "./pending-uploads-card";
import { StatBox } from "./stat-box";
import { overviewView } from "./view";

/** Overview page properties. */
export type OverviewPageProps = {
  /** The full pure application state. */
  state: AppState;

  /** Toggles pause/resume; ignored while the engine is still starting. */
  onPause: () => void;

  /** Opens the sync folder in the desktop file manager. */
  onOpenFolder: () => void;

  /** Navigates to the Conflicts page for conflicts and failed uploads. */
  onOpenAttention: () => void;

  /** Retries one pending upload by root-relative path. */
  onRetryUpload: (path: string) => void;

  /** Deletes one pending local file by root-relative path. */
  onDeleteLocal: (path: string) => void;

  /** Navigates to the full Activity page; the link is hidden when omitted. */
  onViewActivity?: () => void;
};

/** Sync status, summary stats, attention, and recent activity. */
export const OverviewPage = (props: OverviewPageProps) => {
  const view = computed(() => overviewView(props.state));

  return (
    <Page title="Overview" description="Your sync status at a glance">
      <If when={view().guardPaused}>
        <Banner
          tone="danger"
          title="Too many deletes in a short window"
          message="Syncing is paused to protect your Drive. Review the pending deletions, then resume to approve them."
        />
      </If>

      <Card>
        <View style={{ gap: spacing.sm }}>
          <View
            style={{
              flexDirection: "row",
              alignItems: "flex-start",
              justifyContent: "space-between",
              gap: spacing.md,
            }}
          >
            <View style={{ flexShrink: 1, gap: spacing.xxs }}>
              <Typography variant="title">{view().headline}</Typography>
              <Typography
                variant="body"
                tone="muted"
                style={{ numberOfLines: 1 }}
              >
                {view().account}
              </Typography>
            </View>
            <Pill
              label={view().badge.text}
              tone={activityPillTone(view().badge.tone)}
            />
          </View>

          <View
            style={{
              flexDirection: "row",
              flexWrap: "wrap",
              alignItems: "center",
              gap: spacing.xs,
            }}
          >
            <Button
              testID="overview-pause"
              label={view().pause.label}
              disabled={view().pause.action === pauseAction.none}
              onPress={() => props.onPause()}
            />
            <Button
              testID="overview-open-folder"
              label="Open folder"
              tone="secondary"
              onPress={() => props.onOpenFolder()}
            />
          </View>

          <If when={view().hasStatus}>
            <View style={{ flexDirection: "row", gap: spacing.sm }}>
              <Each of={view().stats} key={(stat) => stat.label}>
                {(stat) => <StatBox stat={stat()} />}
              </Each>
            </View>
          </If>
          <If when={!view().hasStatus}>
            <Typography variant="body" tone="muted">
              Collecting the first status snapshot…
            </Typography>
          </If>
        </View>
      </Card>

      <If when={view().pending.length > 0}>
        <PendingUploadsCard
          paths={view().pending}
          onRetry={props.onRetryUpload}
          onDelete={props.onDeleteLocal}
        />
      </If>

      <If when={view().hasAttention}>
        <Card
          title="Needs attention"
          description="Conflicts and failed uploads"
          actions={
            <Button
              testID="overview-review"
              label="Review"
              size="sm"
              tone="ghost"
              onPress={() => props.onOpenAttention()}
            />
          }
        >
          <Typography variant="body" tone="muted">
            {view().attention.summary}
          </Typography>
        </Card>
      </If>

      <Card
        title="Recent activity"
        description="Newest first"
        actions={
          props.onViewActivity ? (
            <Button
              testID="overview-view-activity"
              label="View all"
              size="sm"
              tone="ghost"
              onPress={() => props.onViewActivity?.()}
            />
          ) : undefined
        }
      >
        <If when={view().recent.length === 0}>
          <EmptyState
            title="No activity yet"
            description="Uploads, downloads, deletions, and conflicts will appear here."
          />
        </If>
        <If when={view().recent.length > 0}>
          <Each
            of={view().recent}
            key={(item) => `${item.atUnix}:${item.kind}:${item.path}`}
          >
            {(item) => <ActivityRow item={item} />}
          </Each>
        </If>
      </Card>
    </Page>
  );
};
