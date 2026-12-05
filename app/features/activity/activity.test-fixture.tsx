import { Button } from "@app/components/button";
import { Typography } from "@app/components/typography";
import { createInitialState } from "@app/store/initial";
import { type ActivityFilter, activityFilter } from "@app/store/selectors";
import type { ActivityItem, AppState, EngineStatus } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";
import { ActivityPage } from "./activity-page";

type Scenario = "mixed" | "long" | "empty";

const scenario = signal<Scenario>("mixed");
const filter = signal<ActivityFilter>(activityFilter.all);
const events = signal<string[]>([]);

const record = (event: string) => {
  events.update((items) => [...items, event]);
};

const status = (overrides: Partial<EngineStatus> = {}): EngineStatus => ({
  state: "running",
  mode: "placeholders",
  cacheCap: null,
  cacheUsed: "0",
  syncedNodes: "10",
  dirtyNodes: "0",
  queuedTombstones: "0",
  erroredNodes: "0",
  conflictedNodes: "0",
  needsSignIn: false,
  sidecarUnavailable: false,
  ...overrides,
});

const running = (activity: ActivityItem[]): AppState => {
  const base = createInitialState();
  return {
    ...base,
    session: { ...base.session, phase: "running", email: "user@example.com" },
    engine: { ...base.engine, status: status() },
    activity,
  };
};

const row = (kind: string, path: string, index: number): ActivityItem => ({
  atUnix: 1733500000 - index,
  kind,
  path,
  detail: "",
});

const mixedActivity = (): ActivityItem[] => [
  row("Uploaded", "Uploads/first.txt", 0),
  row("Uploaded", "Uploads/second.txt", 1),
  row("Downloaded", "Downloads/report.pdf", 2),
  row("Trashed", "Archive/old.zip", 3),
  row("Conflict", "Reports/Q3.xlsx", 4),
  row("ConnectionError", "Network/offline.txt", 5),
];

const longActivity = (): ActivityItem[] =>
  Array.from({ length: 40 }, (_, index) =>
    row("Uploaded", `folder/file-${String(index).padStart(2, "0")}.txt`, index),
  );

const activityFor = (): ActivityItem[] => {
  switch (scenario()) {
    case "mixed":
      return mixedActivity();
    case "long":
      return longActivity();
    case "empty":
      return [];
  }
};

const choose = (next: Scenario) => {
  scenario.set(next);
  filter.set(activityFilter.all);
};

const ScenarioButton = (props: { id: Scenario; label: string }) => (
  <Button
    testID={`scenario-${props.id}`}
    label={props.label}
    size="sm"
    tone="ghost"
    onPress={() => choose(props.id)}
  />
);

function ActivityFixture() {
  return (
    <View
      style={{
        flex: 1,
        minHeight: 0,
        backgroundColor: token("background"),
      }}
    >
      <View
        style={{
          flexShrink: 0,
          flexDirection: "row",
          flexWrap: "wrap",
          gap: spacing.xs,
          padding: spacing.sm,
          borderBottomWidth: 1,
          borderStyle: "solid",
          borderColor: token("border"),
        }}
      >
        <ScenarioButton id="mixed" label="Mixed" />
        <ScenarioButton id="long" label="Long" />
        <ScenarioButton id="empty" label="Empty" />
      </View>

      <View style={{ flex: 1, minHeight: 0 }}>
        <ActivityPage
          state={running(activityFor())}
          filter={filter()}
          onFilterChange={(next) => {
            record(`filter:${next}`);
            filter.set(next);
          }}
          onOpenSettings={() => record("settings")}
        />
      </View>

      <Typography
        testID="activity-events"
        variant="caption"
        tone="faint"
        style={{ padding: spacing.sm }}
      >
        {`Events: ${events().join(", ") || "none"}`}
      </Typography>
    </View>
  );
}

mount(() => (
  <Window id="main" title="Activity fixture">
    {ActivityFixture}
  </Window>
));
