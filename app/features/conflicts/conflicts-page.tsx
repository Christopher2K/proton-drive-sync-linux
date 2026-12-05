import { Card } from "@app/components/card";
import { EmptyState } from "@app/components/empty-state";
import { Page } from "@app/components/page";
import { Typography } from "@app/components/typography";
import type { InboxState } from "@app/store/types";
import { radii, spacing } from "@app/styles/theme";
import { computed, token, View } from "nsh";
import { conflictsView } from "./view";

/** Conflicts page properties. */
export type ConflictsPageProps = {
  /** Conflicts and terminally-errored uploads. */
  inbox: InboxState;
};

/** Parked conflicts and failed uploads, or a clean empty state. */
export const ConflictsPage = (props: ConflictsPageProps) => {
  const view = computed(() => conflictsView(props.inbox));

  return (
    <Page title="Conflicts" description="Items that need your attention">
      <If when={view().empty}>
        <Card>
          <EmptyState
            title="Everything is in sync"
            description="No conflicts or failed uploads. Keep-both copies and upload errors will show up here."
          />
        </Card>
      </If>

      <If when={view().conflicts.length > 0}>
        <Card
          title="Conflicts"
          description="The remote copy changed while a local edit was pending"
        >
          <View style={{ gap: spacing.xs }}>
            <Each
              of={view().conflicts}
              key={(conflict, index) => `${index}:${conflict.path}`}
            >
              {(conflict) => (
                <View
                  style={{
                    gap: spacing.xxs,
                    padding: spacing.sm,
                    borderRadius: radii[8],
                    backgroundColor: token("inset"),
                  }}
                >
                  <Typography variant="body" style={{ numberOfLines: 1 }}>
                    {conflict().path}
                  </Typography>
                  <Typography variant="caption" tone="muted">
                    {conflict().description}
                  </Typography>
                </View>
              )}
            </Each>
          </View>
        </Card>
      </If>

      <If when={view().errored.length > 0}>
        <Card
          title="Failed uploads"
          description="These files stay local until the next successful retry"
        >
          <View style={{ gap: spacing.xs }}>
            <Each
              of={view().errored}
              key={(item, index) => `${index}:${item.path}`}
            >
              {(item) => (
                <View
                  style={{
                    gap: spacing.xxs,
                    padding: spacing.sm,
                    borderRadius: radii[8],
                    backgroundColor: token("inset"),
                  }}
                >
                  <Typography variant="body" style={{ numberOfLines: 1 }}>
                    {item().path}
                  </Typography>
                  <Typography variant="caption" tone="danger">
                    {item().message}
                  </Typography>
                </View>
              )}
            </Each>
          </View>
        </Card>
      </If>
    </Page>
  );
};
