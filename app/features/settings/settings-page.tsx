import { Banner } from "@app/components/banner";
import { Button } from "@app/components/button";
import { Card } from "@app/components/card";
import { FieldRow } from "@app/components/field-row";
import { Page } from "@app/components/page";
import { Pill, type PillTone } from "@app/components/pill";
import { Typography } from "@app/components/typography";
import type { SyncMode } from "@app/features/engine/protocol";
import { APP_TITLE, PROTON_DISCLOSURE } from "@app/features/startup/copy";
import { badge, cache, pause, type VisualTone } from "@app/store/selectors";
import { radii, spacing } from "@app/styles/theme";
import { split, token, View } from "nsh";
import { Switch } from "nsh/base";
import { DEFAULT_ROOT_LOCKED_MESSAGE } from "./folder-validation";
import { CachePreset, ModeOption } from "./settings-controls";
import { SettingsDialogs } from "./settings-dialogs";
import { openFolderDialog } from "./settings-dialogs-state";
import type { SettingsProps } from "./settings-types";

const MODE_PLACEHOLDER_DETAIL =
  "Files appear as placeholders at ~0 bytes. Opening one downloads it on the spot; the local cache is capped and cleaned up automatically. Nothing else is stored on disk.";

const MODE_MIRROR_DETAIL =
  "Every file on Drive is downloaded into the sync folder and kept in full — offline by default, uses the same space as your Drive.";

const cacheChoices = [
  { id: "2gb", bytes: String(2 * 1024 ** 3), label: "2 GB" },
  { id: "5gb", bytes: String(5 * 1024 ** 3), label: "5 GB" },
  { id: "10gb", bytes: String(10 * 1024 ** 3), label: "10 GB" },
  { id: "25gb", bytes: String(25 * 1024 ** 3), label: "25 GB" },
  { id: "unlimited", bytes: null, label: "Unlimited" },
] as const;

const pillTone = (tone: VisualTone): PillTone => {
  switch (tone) {
    case "success":
    case "warning":
    case "danger":
    case "accent":
      return tone;
    default:
      return "neutral";
  }
};

const folderDescription = (mode: SyncMode | null): string => {
  switch (mode) {
    case "placeholders":
      return "A placeholder view of your Drive; files hydrate when opened";
    case "mirror":
      return "Everything in this folder is mirrored to Proton Drive";
    default:
      return "Waiting for the sync engine to report the folder layout";
  }
};

/** Presentational Settings screen; all state and effects come from the caller. */
export const SettingsPage = (props: SettingsProps) => {
  const [settings, rest] = split(props, [
    "state",
    "actions",
    "version",
    "rootLocked",
    "rootLockedMessage",
    "errors",
    "platform",
    "disclosure",
  ]);

  const status = () => settings.state.engine.status;
  const effectiveMode = () => status()?.mode ?? null;
  const busy = () => settings.state.session.transition.kind !== "none";
  const modeSwitching = () => {
    const transition = settings.state.session.transition;
    return (
      transition.kind === "modeSwitch" && transition.stage === "inProgress"
    );
  };
  const canInteract = () => settings.state.session.phase === "running";
  const modeLocked = () => !canInteract() || status() === null || busy();
  const signOutLocked = () => !canInteract() || busy();
  const root = () => settings.state.preferences.root;
  const errors = () => settings.errors ?? {};
  const lockedMessage = () =>
    settings.rootLockedMessage ?? DEFAULT_ROOT_LOCKED_MESSAGE;

  const pauseView = () => pause(settings.state);
  const badgeView = () => badge(settings.state);
  const cacheView = () => cache(settings.state);

  const cacheActive = (bytes: string | null) => {
    const current = status();
    return current !== null && current.cacheCap === bytes;
  };

  const beginFolderChange = () => {
    openFolderDialog(root());
  };

  return (
    <View {...rest} style={{ flex: 1, minHeight: 0 }}>
      <Page title="Preferences">
        <If when={modeSwitching()}>
          <Banner
            tone="info"
            title="Switching sync mode…"
            message="The sync engine is restarting with your new setting. This notice clears when the new mode is active."
          />
        </If>

        <If when={settings.state.engine.mountError}>
          <Banner
            tone="warning"
            title="On-demand view unavailable this session"
            message={`The placeholder filesystem could not be mounted (${settings.state.engine.mountError ?? ""}). Files are being materialized in the sync folder instead; the on-demand view returns next time the app starts.`}
          />
        </If>

        <Card
          title="Account"
          description="The Proton account this sync root belongs to"
        >
          <View style={{ gap: spacing.md }}>
            <FieldRow
              label="Signed in as"
              value={settings.state.session.email || "Not signed in"}
            />
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                gap: spacing.md,
              }}
            >
              <Typography
                variant="caption"
                tone="muted"
                style={{ flex: 1, minWidth: 0 }}
              >
                Signing out stops sync and deletes the saved session.
              </Typography>
              <Button
                testID="settings-sign-out"
                label="Sign out…"
                tone="secondary"
                disabled={signOutLocked()}
                onPress={() => settings.actions.requestSignOut()}
              />
            </View>
          </View>
        </Card>

        <Card
          title="Sync mode"
          description="How files in the sync folder are stored locally"
        >
          <View style={{ gap: spacing.sm }}>
            <If when={effectiveMode() === null}>
              <Typography variant="caption" tone="muted">
                Waiting for the sync engine to report the current mode.
              </Typography>
            </If>
            <ModeOption
              testID="settings-mode-placeholders"
              title="On demand (recommended)"
              detail={MODE_PLACEHOLDER_DETAIL}
              selected={effectiveMode() === "placeholders"}
              disabled={modeLocked() || effectiveMode() === "placeholders"}
              onPress={() => settings.actions.requestMode("placeholders")}
            />
            <ModeOption
              testID="settings-mode-mirror"
              title="Mirror everything"
              detail={MODE_MIRROR_DETAIL}
              selected={effectiveMode() === "mirror"}
              disabled={modeLocked() || effectiveMode() === "mirror"}
              onPress={() => settings.actions.requestMode("mirror")}
            />
            <Typography variant="caption" tone="muted">
              Switching modes keeps every file and never deletes from Drive.
            </Typography>

            <If when={effectiveMode() === "placeholders"}>
              <View style={{ gap: spacing.sm }}>
                <View
                  style={{
                    flexDirection: "row",
                    alignItems: "center",
                    justifyContent: "space-between",
                    gap: spacing.sm,
                  }}
                >
                  <Typography variant="body">Local cache</Typography>
                  <Typography variant="caption" tone="muted">
                    {cacheView()?.text ?? "Waiting for cache usage"}
                  </Typography>
                </View>
                <View
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    gap: spacing.xs,
                  }}
                >
                  {cacheChoices.map((choice) => (
                    <CachePreset
                      testID={`settings-cache-${choice.id}`}
                      label={choice.label}
                      active={cacheActive(choice.bytes)}
                      disabled={status() === null || busy()}
                      onPress={() => settings.actions.setCacheCap(choice.bytes)}
                    />
                  ))}
                </View>
                <Typography variant="caption" tone="muted">
                  Files you open are stored locally up to this size; the
                  least-used are cleaned automatically. Pinned files are never
                  cleaned.
                </Typography>
              </View>
            </If>
          </View>
        </Card>

        <Card
          title="Sync folder"
          description={folderDescription(effectiveMode())}
        >
          <View style={{ gap: spacing.sm }}>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                gap: spacing.sm,
                padding: spacing.sm,
                borderRadius: radii[8],
                backgroundColor: token("inset"),
              }}
            >
              <Typography
                variant="body"
                style={{ flex: 1, minWidth: 0, numberOfLines: 1 }}
              >
                {root() || "Waiting for the sync engine"}
              </Typography>
              <View
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  gap: spacing.xs,
                }}
              >
                <Button
                  testID="settings-change-folder"
                  label="Change…"
                  tone="secondary"
                  size="sm"
                  disabled={settings.rootLocked || root() === "" || busy()}
                  onPress={beginFolderChange}
                />
                <Button
                  testID="settings-open-folder"
                  label="Open folder"
                  tone="secondary"
                  size="sm"
                  disabled={root() === ""}
                  onPress={() => settings.actions.openFolder()}
                />
              </View>
            </View>
            <If when={settings.rootLocked}>
              <Typography variant="caption" tone="warning">
                {lockedMessage()}
              </Typography>
            </If>
          </View>
        </Card>

        <Card
          title="Sync engine"
          description="Pause at any time; changes are buffered and applied on resume"
        >
          <View style={{ gap: spacing.sm }}>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
              }}
            >
              <Typography variant="body" tone="muted">
                Status
              </Typography>
              <Pill
                label={badgeView().text}
                tone={pillTone(badgeView().tone)}
              />
            </View>
            <Button
              testID="settings-pause"
              label={pauseView().label}
              disabled={pauseView().action === "none"}
              onPress={() => settings.actions.togglePause()}
              style={{ alignSelf: "stretch" }}
            />
          </View>
        </Card>

        <Card
          title="Startup"
          description="Keep syncing in the background without opening the dashboard"
        >
          <View style={{ gap: spacing.sm }}>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                gap: spacing.md,
              }}
            >
              <View style={{ flex: 1, minWidth: 0, gap: spacing.xxs }}>
                <Typography variant="body">Start at login</Typography>
                <Typography variant="caption" tone="muted">
                  Launches minimized to the tray when you sign in, so files keep
                  syncing. Close the dashboard at any time to keep the app
                  running in the background.
                </Typography>
              </View>
              <Switch
                testID="settings-autostart"
                accessibilityLabel="Start at login"
                checked={settings.state.preferences.autostartEnabled}
                onChange={(event) =>
                  settings.actions.setAutostart(event.checked)
                }
                trackStyle={{
                  flexDirection: "row",
                  alignItems: "center",
                  width: 38,
                  height: 22,
                  padding: 2,
                  borderRadius: radii.pill,
                  backgroundColor: token(
                    settings.state.preferences.autostartEnabled
                      ? "primary"
                      : "border-strong",
                  ),
                }}
                thumbStyle={{
                  width: 18,
                  height: 18,
                  marginLeft: settings.state.preferences.autostartEnabled
                    ? 16
                    : 0,
                  borderRadius: radii.pill,
                  backgroundColor: token("foreground"),
                }}
              />
            </View>
            <If when={settings.state.preferences.autostartError}>
              <Typography variant="caption" tone="danger">
                {`Could not update the login entry: ${settings.state.preferences.autostartError}`}
              </Typography>
            </If>
          </View>
        </Card>

        <Card
          title="About"
          description="A third-party client built on Proton's official Drive SDK"
        >
          <View style={{ gap: spacing.sm }}>
            <FieldRow
              label="Application"
              value={`${APP_TITLE} ${settings.version}`}
            />
            <FieldRow label="Platform" value={settings.platform ?? "Linux"} />
            <View
              style={{
                padding: spacing.sm,
                borderRadius: radii[8],
                backgroundColor: token("inset"),
              }}
            >
              <Typography variant="caption" tone="muted">
                {settings.disclosure ?? PROTON_DISCLOSURE}
              </Typography>
            </View>
            <View
              style={{
                flexDirection: "row",
                justifyContent: "flex-end",
              }}
            >
              <Button
                testID="settings-quit"
                label="Quit application"
                tone="ghost"
                onPress={() => settings.actions.quit()}
              />
            </View>
          </View>
        </Card>
      </Page>

      <SettingsDialogs
        state={settings.state}
        actions={settings.actions}
        errors={errors()}
        rootLocked={settings.rootLocked ?? false}
        rootLockedMessage={lockedMessage()}
      />
    </View>
  );
};
