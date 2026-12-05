import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { EmptyState } from "@app/components/empty-state";
import { Page } from "@app/components/page";
import { Typography } from "@app/components/typography";
import type { ActivityFilter } from "@app/store/selectors";
import type { AppState } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { computed, List, token, View } from "nsh";
import { ActivityRow } from "./activity-row";
import { activityView } from "./view";

/** Activity page properties. */
export type ActivityPageProps = {
  /** The full pure application state. */
  state: AppState;

  /** The selected activity filter. */
  filter: ActivityFilter;

  /** Selects another activity filter. */
  onFilterChange: (filter: ActivityFilter) => void;

  /** Opens the Settings page for activity-related controls. */
  onOpenSettings: () => void;
};

/** Filter chips, counts, and a bounded newest-first activity list. */
export const ActivityPage = (props: ActivityPageProps) => {
  const view = computed(() => activityView(props.state, props.filter));

  return (
    <Page
      title="Activity"
      description="Recent uploads, downloads, and remote changes"
    >
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          gap: spacing.xs,
        }}
      >
        <Each of={view().filters} key={(filter) => filter.filter}>
          {(filter) => (
            <Button
              testID={`activity-filter-${filter().filter}`}
              label={`${filter().label} ${filter().count}`}
              size="sm"
              tone={filter().active ? "primary" : "secondary"}
              selected={filter().active}
              onPress={() => props.onFilterChange(filter().filter)}
            />
          )}
        </Each>
      </View>

      <Card
        title={view().countLabel}
        actions={
          <Button
            testID="activity-settings"
            label="Settings"
            size="sm"
            tone="ghost"
            onPress={() => props.onOpenSettings()}
          />
        }
      >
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
            Time
          </Typography>
          <Typography variant="caption" tone="faint" style={{ width: 92 }}>
            Event
          </Typography>
          <Typography variant="caption" tone="faint" style={{ flex: 1 }}>
            Path
          </Typography>
        </View>

        <List
          testID="activity-list"
          viewport="parent"
          each={view().rows}
          keyExtractor={(item) => `${item.atUnix}:${item.kind}:${item.path}`}
          estimatedItemSize={43}
          empty={
            <EmptyState
              title="Nothing here yet"
              description="Sync activity will show up as files move in either direction."
            />
          }
        >
          {(item) => <ActivityRow item={item} />}
        </List>
      </Card>
    </Page>
  );
};
