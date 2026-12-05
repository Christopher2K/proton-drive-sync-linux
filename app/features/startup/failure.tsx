import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { Typography } from "@app/components/typography";
import { layout, radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, ViewStyle } from "nsh/types";
import { BrandBlock } from "./brand-block";

/** Automatic engine restart state shown by the failure surface. */
export type FailureState =
  | {
      /** No automatic retry is scheduled; only manual recovery is available. */
      kind: "failed";
    }
  | {
      /** A retry is scheduled or starting. */
      kind: "retrying";
      /** The attempt being made, from 1. */
      attempt: number;
      /** The automatic retry limit. */
      maxAttempts: number;
      /** The delay before the next attempt, when one is scheduled. */
      retryIn?: string;
    }
  | {
      /** Automatic retries are used up. */
      kind: "exhausted";
      /** The automatic retry limit that was reached. */
      maxAttempts: number;
    };

/** Failure surface properties. */
export type FailureProps = {
  /** Fatal engine message; defaults to the current MyGo fallback. */
  message?: string;
  /** Current failure and automatic retry state. */
  state: FailureState;
  /** Restarts the engine now. */
  onRetry: () => void;
  /** Quits the application; the action is hidden when omitted. */
  onQuit?: () => void;
  /** Native styles applied after the failure defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Copy for the current automatic restart state. */
export const failureRetryMessage = (state: FailureState) => {
  if (state.kind === "failed") return "";
  if (state.kind === "retrying") {
    return state.retryIn
      ? `Retrying automatically in ${state.retryIn} (attempt ${state.attempt} of ${state.maxAttempts})…`
      : `Retrying now (attempt ${state.attempt} of ${state.maxAttempts})…`;
  }

  return `Automatic retries exhausted after ${state.maxAttempts} attempts. Use Try again to restart manually.`;
};

/** Centered fatal-error surface with retry and quit actions. */
export const Failure = (props: FailureProps) => {
  const [failure, rest] = split(props, [
    "message",
    "state",
    "onRetry",
    "onQuit",
    "style",
  ]);

  return (
    <View
      {...rest}
      testID="failure"
      style={[
        {
          flex: 1,
          minHeight: 0,
          alignItems: "center",
          justifyContent: "center",
          padding: spacing.xl,
        },
        failure.style,
      ]}
    >
      <Card
        padding={layout.authCardPadding}
        style={{
          width: layout.failureCardWidth,
          maxWidth: "92%",
          borderRadius: radii[14],
        }}
        contentStyle={{ gap: spacing.md }}
      >
        <BrandBlock />
        <Typography variant="heading" style={{ color: token("destructive") }}>
          Sync is stopped
        </Typography>
        <View
          style={{
            padding: spacing.sm,
            borderRadius: radii[8],
            backgroundColor: token("inset"),
          }}
        >
          <Typography variant="body" tone="muted">
            {failure.message ?? "The sync engine stopped unexpectedly."}
          </Typography>
        </View>
        <If when={failureRetryMessage(failure.state)}>
          <Typography variant="caption" tone="muted">
            {failureRetryMessage(failure.state)}
          </Typography>
        </If>
        <View
          style={{
            flexDirection: "row",
            alignItems: "center",
            gap: spacing.sm,
          }}
        >
          <Button label="Try again" onPress={failure.onRetry} />
          <If when={failure.onQuit}>
            <Button
              label="Quit"
              tone="secondary"
              onPress={() => failure.onQuit?.()}
            />
          </If>
        </View>
      </Card>
    </View>
  );
};
