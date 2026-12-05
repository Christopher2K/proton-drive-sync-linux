import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { StatusDot } from "@app/components/status-dot";
import { Typography } from "@app/components/typography";
import { layout, radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import type { StyleProp, ViewStyle } from "nsh/types";
import { BrandBlock } from "./brand-block";
import { PROTON_DISCLOSURE } from "./copy";

/** Login surface state. */
export type LoginState =
  | { kind: "idle" }
  | { kind: "waiting" }
  | {
      kind: "url";
      /** Browser sign-in URL. */
      url: string;
      /** Optional Proton verification code shown to the user. */
      userCode?: string;
    }
  | {
      kind: "failed";
      /** Sign-in failure text. */
      error: string;
    };

/** Login surface properties. */
export type LoginProps = {
  /** Current login state. */
  state: LoginState;
  /** Starts the browser sign-in flow. */
  onSignIn: () => void;
  /** Opens the current sign-in URL again. */
  onOpenUrl: () => void;
  /** Third-party disclosure; defaults to the required Proton notice. */
  disclosure?: string;
  /** Native styles applied after the login defaults. */
  style?: StyleProp<ViewStyle>;
};

/** Centered browser-login surface with the current sign-in state. */
export const Login = (props: LoginProps) => {
  const [login, rest] = split(props, [
    "state",
    "onSignIn",
    "onOpenUrl",
    "disclosure",
    "style",
  ]);

  return (
    <View
      {...rest}
      testID="login"
      style={[
        {
          flex: 1,
          minHeight: 0,
          alignItems: "center",
          justifyContent: "center",
          padding: spacing.xl,
        },
        login.style,
      ]}
    >
      <Card
        padding={layout.authCardPadding}
        style={{
          width: layout.loginCardWidth,
          maxWidth: "92%",
          borderRadius: radii[14],
        }}
        contentStyle={{ gap: spacing.md }}
      >
        <BrandBlock />
        <View
          style={{
            padding: spacing.sm,
            borderRadius: radii[8],
            backgroundColor: token("inset"),
          }}
        >
          <Typography variant="caption" tone="muted">
            {login.disclosure ?? PROTON_DISCLOSURE}
          </Typography>
        </View>

        <If when={login.state.kind === "idle"}>
          <View style={{ gap: spacing.md }}>
            <Typography variant="body" tone="muted">
              Sign in with your Proton account to start syncing. Your browser
              handles the sign-in — this app never sees your password.
            </Typography>
            <Button
              label="Sign in with Proton"
              onPress={login.onSignIn}
              style={{ alignSelf: "flex-start" }}
            />
          </View>
        </If>

        <If when={login.state.kind === "waiting"}>
          <View style={{ gap: spacing.xs }}>
            <Typography variant="body">
              Opening the Proton sign-in page…
            </Typography>
            <Typography variant="caption" tone="muted">
              If nothing happens, check that a browser is available.
            </Typography>
          </View>
        </If>

        <If when={login.state.kind === "url"}>
          <View style={{ gap: spacing.md }}>
            <Typography variant="body">
              Finish signing in in the browser window that just opened.
            </Typography>
            <If when={login.state.kind === "url" && login.state.userCode}>
              <View
                style={{
                  gap: spacing.xxs,
                  padding: spacing.sm,
                  borderRadius: radii[8],
                  backgroundColor: token("inset"),
                }}
              >
                <Typography variant="caption" tone="muted">
                  Verification code
                </Typography>
                <Typography
                  variant="display"
                  weight="semibold"
                  style={{ fontSize: 28, letterSpacing: 2 }}
                >
                  {login.state.kind === "url" ? login.state.userCode : ""}
                </Typography>
              </View>
            </If>
            <Typography
              variant="caption"
              tone="faint"
              style={{ numberOfLines: 1 }}
            >
              {login.state.kind === "url" ? login.state.url : ""}
            </Typography>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                gap: spacing.sm,
              }}
            >
              <Button
                label="Open sign-in page again"
                tone="secondary"
                onPress={login.onOpenUrl}
              />
              <StatusDot tone="accent" label="Waiting for sign-in…" />
            </View>
          </View>
        </If>

        <If when={login.state.kind === "failed"}>
          <View style={{ gap: spacing.md }}>
            <Typography variant="body" style={{ color: token("destructive") }}>
              {login.state.kind === "failed"
                ? `Sign-in failed: ${login.state.error}`
                : ""}
            </Typography>
            <Button
              label="Try again"
              onPress={login.onSignIn}
              style={{ alignSelf: "flex-start" }}
            />
          </View>
        </If>
      </Card>
    </View>
  );
};
