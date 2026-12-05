import { Button } from "@app/components/button";
import { Typography } from "@app/components/typography";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";
import { Failure } from "./failure";
import type { LoginState } from "./login";
import { Login } from "./login";
import { Splash } from "./splash";

type Scenario =
  | "splash"
  | "failure-retry"
  | "failure-manual"
  | "failure-now"
  | "failure-exhausted"
  | "login-idle"
  | "login-waiting"
  | "login-url"
  | "login-failed"
  | "login-reactive";

const scenario = signal<Scenario>("splash");
const events = signal<string[]>([]);
const reactiveLogin = signal<LoginState>({ kind: "idle" });

const record = (event: string) => {
  events.update((items) => [...items, event]);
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

function StartupFixture() {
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
        <ScenarioButton id="splash" label="Splash" />
        <ScenarioButton id="failure-retry" label="Failure retry" />
        <ScenarioButton id="failure-manual" label="Failure manual" />
        <ScenarioButton id="failure-now" label="Failure now" />
        <ScenarioButton id="failure-exhausted" label="Failure exhausted" />
        <ScenarioButton id="login-idle" label="Login idle" />
        <ScenarioButton id="login-waiting" label="Login waiting" />
        <ScenarioButton id="login-url" label="Login URL" />
        <ScenarioButton id="login-failed" label="Login failed" />
        <ScenarioButton id="login-reactive" label="Login reactive" />
      </View>

      <View style={{ flex: 1, minHeight: 0 }}>
        <If when={scenario() === "splash"}>
          <Splash />
        </If>

        <If when={scenario() === "failure-retry"}>
          <Failure
            message="Engine exited unexpectedly."
            state={{
              kind: "retrying",
              attempt: 2,
              maxAttempts: 5,
              retryIn: "4s",
            }}
            onRetry={() => record("retry")}
            onQuit={() => record("quit")}
          />
        </If>

        <If when={scenario() === "failure-manual"}>
          <Failure
            message="Engine exited unexpectedly."
            state={{ kind: "failed" }}
            onRetry={() => record("retry")}
            onQuit={() => record("quit")}
          />
        </If>

        <If when={scenario() === "failure-now"}>
          <Failure
            message="Engine exited unexpectedly."
            state={{ kind: "retrying", attempt: 2, maxAttempts: 5 }}
            onRetry={() => record("retry")}
          />
        </If>

        <If when={scenario() === "failure-exhausted"}>
          <Failure
            message="Engine exited unexpectedly."
            state={{ kind: "exhausted", maxAttempts: 5 }}
            onRetry={() => record("retry")}
            onQuit={() => record("quit")}
          />
        </If>

        <If when={scenario() === "login-idle"}>
          <Login
            state={{ kind: "idle" }}
            onSignIn={() => record("sign-in")}
            onOpenUrl={() => record("open-url")}
          />
        </If>

        <If when={scenario() === "login-waiting"}>
          <Login
            state={{ kind: "waiting" }}
            onSignIn={() => record("sign-in")}
            onOpenUrl={() => record("open-url")}
          />
        </If>

        <If when={scenario() === "login-url"}>
          <Login
            state={{
              kind: "url",
              url: "https://account.proton.me/desktop/login#payload=test",
              userCode: "ABCD-EFGH",
            }}
            onSignIn={() => record("sign-in")}
            onOpenUrl={() => record("open-url")}
          />
        </If>

        <If when={scenario() === "login-failed"}>
          <Login
            state={{
              kind: "failed",
              error: "The sign-in session expired.",
            }}
            onSignIn={() => record("sign-in")}
            onOpenUrl={() => record("open-url")}
          />
        </If>

        <If when={scenario() === "login-reactive"}>
          <Login
            state={reactiveLogin()}
            onSignIn={() => record("sign-in")}
            onOpenUrl={() => record("open-url")}
          />
          <View
            style={{
              position: "absolute",
              right: spacing.md,
              bottom: spacing.md,
            }}
          >
            <Button
              testID="advance-login"
              label="Advance login"
              size="sm"
              onPress={() => reactiveLogin.set({ kind: "waiting" })}
            />
          </View>
        </If>
      </View>

      <Typography
        testID="events"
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
  <Window id="main" title="Startup fixture">
    {StartupFixture}
  </Window>
));
