import { Button } from "@app/components/button";
import { Typography } from "@app/components/typography";
import { createInitialState } from "@app/store/initial";
import type { AppState, EngineStatus } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";
import { OverviewPage } from "./overview-page";

type Scenario = "normal" | "waiting" | "guard" | "attention" | "empty";

const scenario = signal<Scenario>("normal");
const events = signal<string[]>([]);

const record = (event: string) => {
  events.update((items) => [...items, event]);
};

const status = (overrides: Partial<EngineStatus> = {}): EngineStatus => ({
  state: "running",
  mode: "placeholders",
  cacheCap: null,
  cacheUsed: "1073741824",
  syncedNodes: "42",
  dirtyNodes: "0",
  queuedTombstones: "0",
  erroredNodes: "0",
  conflictedNodes: "0",
  needsSignIn: false,
  sidecarUnavailable: false,
  ...overrides,
});

const running = (
  overrides: Partial<EngineStatus> = {},
  inbox: AppState["inbox"] | null = null,
  activity: AppState["activity"] = [],
): AppState => {
  const base = createInitialState();
  return {
    ...base,
    session: { ...base.session, phase: "running", email: "user@example.com" },
    engine: { ...base.engine, status: status(overrides) },
    inbox: inbox ?? base.inbox,
    activity,
  };
};

const sampleActivity = (): AppState["activity"] => [
  {
    atUnix: 1733500000,
    kind: "Uploaded",
    path: "Documents/notes.txt",
    detail: "",
  },
  {
    atUnix: 1733499900,
    kind: "Downloaded",
    path: "Photos/holiday.jpg",
    detail: "",
  },
  {
    atUnix: 1733499800,
    kind: "Trashed",
    path: "Archive/old.zip",
    detail: "",
  },
  {
    atUnix: 1733499700,
    kind: "Conflict",
    path: "Reports/Q3.xlsx",
    detail: "",
  },
];

const normalState = () => running({}, null, sampleActivity());

const waitingState = () => createInitialState();

const guardState = () =>
  running({ state: "guard-paused", queuedTombstones: "120" });

const attentionState = () =>
  running(
    { conflictedNodes: "2", erroredNodes: "1" },
    {
      conflicts: ["Reports/Q3.xlsx", "Notes/todo.md"],
      errored: [{ path: "Photos/big.png", error: "Quota exceeded" }],
      pending: [],
    },
  );

const emptyState = () => running();

const ScenarioButton = (props: { id: Scenario; label: string }) => (
  <Button
    testID={`scenario-${props.id}`}
    label={props.label}
    size="sm"
    tone="ghost"
    onPress={() => scenario.set(props.id)}
  />
);

function OverviewFixture() {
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
        <ScenarioButton id="normal" label="Normal" />
        <ScenarioButton id="waiting" label="Waiting" />
        <ScenarioButton id="guard" label="Guard" />
        <ScenarioButton id="attention" label="Attention" />
        <ScenarioButton id="empty" label="Empty" />
      </View>

      <View style={{ flex: 1, minHeight: 0 }}>
        <If when={scenario() === "normal"}>
          <OverviewPage
            state={normalState()}
            onPause={() => record("pause")}
            onOpenFolder={() => record("open-folder")}
            onOpenAttention={() => record("attention")}
            onRetryUpload={(path) => record(`retry:${path}`)}
            onDeleteLocal={(path) => record(`delete:${path}`)}
            onViewActivity={() => record("view-activity")}
          />
        </If>

        <If when={scenario() === "waiting"}>
          <OverviewPage
            state={waitingState()}
            onPause={() => record("pause")}
            onOpenFolder={() => record("open-folder")}
            onOpenAttention={() => record("attention")}
            onRetryUpload={(path) => record(`retry:${path}`)}
            onDeleteLocal={(path) => record(`delete:${path}`)}
          />
        </If>

        <If when={scenario() === "guard"}>
          <OverviewPage
            state={guardState()}
            onPause={() => record("pause")}
            onOpenFolder={() => record("open-folder")}
            onOpenAttention={() => record("attention")}
            onRetryUpload={(path) => record(`retry:${path}`)}
            onDeleteLocal={(path) => record(`delete:${path}`)}
          />
        </If>

        <If when={scenario() === "attention"}>
          <OverviewPage
            state={attentionState()}
            onPause={() => record("pause")}
            onOpenFolder={() => record("open-folder")}
            onOpenAttention={() => record("attention")}
            onRetryUpload={(path) => record(`retry:${path}`)}
            onDeleteLocal={(path) => record(`delete:${path}`)}
          />
        </If>

        <If when={scenario() === "empty"}>
          <OverviewPage
            state={emptyState()}
            onPause={() => record("pause")}
            onOpenFolder={() => record("open-folder")}
            onOpenAttention={() => record("attention")}
            onRetryUpload={(path) => record(`retry:${path}`)}
            onDeleteLocal={(path) => record(`delete:${path}`)}
          />
        </If>
      </View>

      <Typography
        testID="overview-events"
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
  <Window id="main" title="Overview fixture">
    {OverviewFixture}
  </Window>
));
