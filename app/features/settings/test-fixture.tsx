import { Button } from "@app/components/button";
import { Typography } from "@app/components/typography";
import type {
  AppState,
  EngineStatus,
  SessionTransition,
} from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { mount, signal, token, View } from "nsh";
import { Window } from "nsh/desktop";
import { resetSettingsDialogs } from "./settings-dialogs-state";
import { SettingsPage } from "./settings-page";
import type { SettingsActions, SettingsErrors } from "./settings-types";

const GIB = 1024 ** 3;
const ROOT = "/home/me/ProtonDrive";
const NEXT_ROOT = "/home/me/NextDrive";

type Scenario =
  | "placeholders"
  | "mirror"
  | "unknown"
  | "mount-error"
  | "autostart-error"
  | "sign-out-confirm"
  | "sign-out-progress"
  | "sign-out-error"
  | "mode-mirror"
  | "mode-placeholders"
  | "mode-progress"
  | "mode-error"
  | "folder-confirm"
  | "folder-progress"
  | "folder-error"
  | "locked";

const scenarios: readonly { id: Scenario; label: string }[] = [
  { id: "placeholders", label: "Placeholders" },
  { id: "mirror", label: "Mirror" },
  { id: "unknown", label: "Unknown status" },
  { id: "mount-error", label: "Mount notice" },
  { id: "autostart-error", label: "Autostart error" },
  { id: "sign-out-confirm", label: "Sign out confirm" },
  { id: "sign-out-progress", label: "Sign out progress" },
  { id: "sign-out-error", label: "Sign out error" },
  { id: "mode-mirror", label: "Mode to mirror" },
  { id: "mode-placeholders", label: "Mode to placeholders" },
  { id: "mode-progress", label: "Mode progress" },
  { id: "mode-error", label: "Mode error" },
  { id: "folder-confirm", label: "Folder confirm" },
  { id: "folder-progress", label: "Folder progress" },
  { id: "folder-error", label: "Folder error" },
  { id: "locked", label: "Locked root" },
];

const statusFor = (mode: "mirror" | "placeholders"): EngineStatus => ({
  state: "running",
  mode,
  cacheCap: String(10 * GIB),
  cacheUsed: String(5 * GIB),
  syncedNodes: "10",
  dirtyNodes: "0",
  queuedTombstones: "0",
  erroredNodes: "0",
  conflictedNodes: "0",
  needsSignIn: false,
  sidecarUnavailable: false,
});

const transitionFor = (scenario: Scenario): SessionTransition => {
  switch (scenario) {
    case "sign-out-confirm":
    case "sign-out-error":
      return { kind: "signOut", stage: "confirming" };
    case "sign-out-progress":
      return { kind: "signOut", stage: "inProgress" };
    case "mode-mirror":
    case "mode-error":
      return { kind: "modeSwitch", stage: "confirming", to: "mirror" };
    case "mode-placeholders":
      return { kind: "modeSwitch", stage: "confirming", to: "placeholders" };
    case "mode-progress":
      return { kind: "modeSwitch", stage: "inProgress", to: "placeholders" };
    case "folder-confirm":
    case "folder-error":
      return { kind: "folderChange", stage: "confirming", root: NEXT_ROOT };
    case "folder-progress":
      return { kind: "folderChange", stage: "inProgress", root: NEXT_ROOT };
    default:
      return { kind: "none" };
  }
};

const stateFor = (scenario: Scenario): AppState => {
  const unknown = scenario === "unknown";
  const mode =
    scenario === "mirror" ||
    scenario === "mode-mirror" ||
    scenario === "mode-error"
      ? "mirror"
      : "placeholders";
  const transition = transitionFor(scenario);

  return {
    session: {
      phase: unknown ? "starting" : "running",
      email: unknown ? "" : "a@b.c",
      login: { kind: "idle" },
      fatal: "",
      page: "settings",
      transition,
    },
    engine: {
      generation: 1,
      nativeSeq: 1,
      instance: unknown ? null : "instance-1",
      protocolSeq: unknown ? null : "1",
      status: unknown ? null : statusFor(mode),
      retry: null,
      stop: null,
      layoutMigrated: false,
      mountError:
        scenario === "mount-error" ? "/dev/fuse is unavailable" : null,
      engineStarted: !unknown,
    },
    activity: [],
    inbox: { conflicts: [], errored: [], pending: [] },
    preferences: {
      root: ROOT,
      effectiveMode: unknown ? null : mode,
      cacheCap: unknown ? null : String(10 * GIB),
      cacheCapKnown: !unknown,
      autostartEnabled: scenario !== "autostart-error",
      autostartError: scenario === "autostart-error" ? "permission denied" : "",
    },
  };
};

const scenario = signal<Scenario>("placeholders");
const settingsState = signal<AppState>(stateFor("placeholders"));
const events = signal<string[]>([]);
const errors = signal<SettingsErrors>({});
const rootLocked = signal(false);

const record = (event: string) => {
  events.update((items) => [...items, event]);
};

const clearTransition = () => {
  settingsState.update((state) => ({
    ...state,
    session: { ...state.session, transition: { kind: "none" } },
  }));
};

const actions: SettingsActions = {
  togglePause: () => record("pause"),
  setCacheCap: (bytes) => record(`cache:${bytes ?? "unlimited"}`),
  requestMode: (mode) => record(`request-mode:${mode}`),
  confirmModeSwitch: () => record("confirm-mode"),
  cancelModeSwitch: () => {
    record("cancel-mode");
    clearTransition();
  },
  requestSignOut: () => record("request-signout"),
  confirmSignOut: () => record("confirm-signout"),
  cancelSignOut: () => {
    record("cancel-signout");
    clearTransition();
  },
  saveFolder: (root) => record(`save-folder:${root}`),
  cancelFolderChange: () => {
    record("cancel-folder");
    clearTransition();
  },
  openFolder: () => record("open-folder"),
  setAutostart: (enabled) => record(`autostart:${enabled}`),
  quit: () => record("quit"),
};

const choose = (next: Scenario) => {
  resetSettingsDialogs();
  errors.set({});
  rootLocked.set(false);

  if (next === "sign-out-error") {
    errors.set({ signOut: "Network unavailable." });
  }
  if (next === "mode-error") {
    errors.set({ mode: "The engine refused the restart." });
  }
  if (next === "folder-error") {
    errors.set({ folder: "Could not create that folder: Permission denied." });
  }
  if (next === "locked") rootLocked.set(true);

  settingsState.set(stateFor(next));
  scenario.set(next);
};

function SettingsFixture() {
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
        {scenarios.map((item) => (
          <Button
            testID={`scenario-${item.id}`}
            label={item.label}
            size="sm"
            tone={scenario() === item.id ? "primary" : "ghost"}
            onPress={() => choose(item.id)}
          />
        ))}
      </View>

      <View style={{ flex: 1, minHeight: 0 }}>
        <SettingsPage
          state={settingsState()}
          actions={actions}
          version="0.6.4"
          rootLocked={rootLocked()}
          errors={errors()}
        />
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
  <Window id="main" title="Settings fixture">
    {SettingsFixture}
  </Window>
));
