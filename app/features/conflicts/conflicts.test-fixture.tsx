import { Button } from "@app/components/button";
import { Typography } from "@app/components/typography";
import type { InboxState } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";
import { ConflictsPage } from "./conflicts-page";

type Scenario = "empty" | "both" | "conflicts" | "errors";

const scenario = signal<Scenario>("empty");

const inboxFor = (): InboxState => {
  switch (scenario()) {
    case "empty":
      return { conflicts: [], errored: [], pending: [] };
    case "both":
      return {
        conflicts: ["Reports/Q3.xlsx", "Notes/todo.md"],
        errored: [{ path: "Photos/big.png", error: "Quota exceeded" }],
        pending: [],
      };
    case "conflicts":
      return { conflicts: ["Reports/Q3.xlsx"], errored: [], pending: [] };
    case "errors":
      return {
        conflicts: [],
        errored: [{ path: "Photos/big.png", error: "" }],
        pending: [],
      };
  }
};

const ScenarioButton = (props: { id: Scenario; label: string }) => (
  <Button
    testID={`scenario-${props.id}`}
    label={props.label}
    size="sm"
    tone="ghost"
    onPress={() => scenario.set(props.id)}
  />
);

function ConflictsFixture() {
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
        <ScenarioButton id="empty" label="Empty" />
        <ScenarioButton id="both" label="Both" />
        <ScenarioButton id="conflicts" label="Conflicts" />
        <ScenarioButton id="errors" label="Errors" />
      </View>

      <View style={{ flex: 1, minHeight: 0 }}>
        <If when={scenario() === "empty"}>
          <ConflictsPage inbox={inboxFor()} />
        </If>
        <If when={scenario() === "both"}>
          <ConflictsPage inbox={inboxFor()} />
        </If>
        <If when={scenario() === "conflicts"}>
          <ConflictsPage inbox={inboxFor()} />
        </If>
        <If when={scenario() === "errors"}>
          <ConflictsPage inbox={inboxFor()} />
        </If>
      </View>

      <Typography
        testID="conflicts-scenario"
        variant="caption"
        tone="faint"
        style={{ padding: spacing.sm }}
      >
        {`Scenario: ${scenario()}`}
      </Typography>
    </View>
  );
}

mount(() => (
  <Window id="main" title="Conflicts fixture">
    {ConflictsFixture}
  </Window>
));
