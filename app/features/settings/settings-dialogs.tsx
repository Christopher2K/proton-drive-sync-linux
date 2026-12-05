import { Button } from "@app/components/button";
import { Modal } from "@app/components/modal";
import { StatusDot } from "@app/components/status-dot";
import { Typography } from "@app/components/typography";
import type { AppState } from "@app/store/types";
import { spacing } from "@app/styles/theme";
import { split, View } from "nsh";
import {
  DEFAULT_ROOT_LOCKED_MESSAGE,
  validateFolderPath,
} from "./folder-validation";
import { FolderInput } from "./settings-controls";
import {
  closeFolderDialog,
  folderDialogOpen,
  folderDraft,
  folderValidationError,
} from "./settings-dialogs-state";
import type { SettingsActions, SettingsErrors } from "./settings-types";

/** Which Settings dialog is visible, in MyGo's precedence order. */
export type SettingsDialogKind = "none" | "signOut" | "modeSwitch" | "folder";

/** Resolves the visible dialog; sign-out wins over mode, then folder. */
export const settingsDialogKind = (
  state: AppState,
  folderOpen: boolean,
): SettingsDialogKind => {
  switch (state.session.transition.kind) {
    case "signOut":
      return "signOut";
    case "modeSwitch":
      return "modeSwitch";
    case "folderChange":
      return "folder";
    case "none":
      return folderOpen ? "folder" : "none";
  }
};

/** Dialog properties. */
export type SettingsDialogsProps = {
  /** Explicit application state. */
  state: AppState;
  /** Typed intents. */
  actions: SettingsActions;
  /** Parent/native errors. */
  errors: SettingsErrors;
  /** Whether PDS_SYNC_ROOT fixes the folder. */
  rootLocked: boolean;
  /** Explanation for a locked folder. */
  rootLockedMessage: string;
};

/** Sign-out, mode-switch, and folder-change dialogs with MyGo copy. */
export const SettingsDialogs = (props: SettingsDialogsProps) => {
  const [dialogs, rest] = split(props, [
    "state",
    "actions",
    "errors",
    "rootLocked",
    "rootLockedMessage",
  ]);

  const kind = () => settingsDialogKind(dialogs.state, folderDialogOpen());
  const transition = () => dialogs.state.session.transition;
  const account = () => dialogs.state.session.email || "Not signed in";
  const modeTarget = () => {
    const current = transition();
    return current.kind === "modeSwitch" ? current.to : null;
  };
  const modeProgress = () => {
    const current = transition();
    return current.kind === "modeSwitch" && current.stage === "inProgress";
  };
  const signOutProgress = () => {
    const current = transition();
    return current.kind === "signOut" && current.stage === "inProgress";
  };
  const folderProgress = () => {
    const current = transition();
    return current.kind === "folderChange" && current.stage === "inProgress";
  };
  const folderValue = () => {
    const current = transition();
    const fallback =
      current.kind === "folderChange"
        ? current.root
        : dialogs.state.preferences.root;
    return folderDraft() ?? fallback;
  };
  const lockedMessage = () =>
    dialogs.rootLockedMessage || DEFAULT_ROOT_LOCKED_MESSAGE;
  const folderError = () =>
    folderValidationError() || dialogs.errors.folder || "";

  const submitFolder = () => {
    const result = validateFolderPath(folderValue(), {
      currentRoot: dialogs.state.preferences.root,
      locked: dialogs.rootLocked,
      lockedMessage: lockedMessage(),
    });
    if (!result.ok) {
      folderValidationError.set(result.message);
      return;
    }

    folderValidationError.set("");
    const unchanged = result.root === dialogs.state.preferences.root;
    closeFolderDialog();
    if (!unchanged) dialogs.actions.saveFolder(result.root);
  };

  const cancelFolder = () => {
    closeFolderDialog();
    dialogs.actions.cancelFolderChange();
  };

  return (
    <View {...rest}>
      <If when={kind() === "signOut"}>
        <Modal
          open
          testID="settings-sign-out-dialog"
          title={`Sign out of ${account()}?`}
          width={430}
          onClose={
            signOutProgress()
              ? undefined
              : () => dialogs.actions.cancelSignOut()
          }
          actions={
            signOutProgress() ? undefined : (
              <View style={{ flexDirection: "row", gap: spacing.sm }}>
                <Button
                  testID="settings-sign-out-confirm"
                  label="Sign out"
                  tone="danger"
                  onPress={() => dialogs.actions.confirmSignOut()}
                />
                <Button
                  testID="settings-sign-out-cancel"
                  label="Cancel"
                  tone="secondary"
                  onPress={() => dialogs.actions.cancelSignOut()}
                />
              </View>
            )
          }
        >
          <Typography variant="body" tone="muted">
            Sync will stop and the saved session will be deleted. Files on disk
            are kept, and you can sign back in at any time.
          </Typography>
          <If when={signOutProgress()}>
            <StatusDot tone="accent" label="Signing out…" />
          </If>
          <If when={dialogs.errors.signOut}>
            <Typography variant="caption" tone="danger">
              {`Could not sign out: ${dialogs.errors.signOut ?? ""}`}
            </Typography>
          </If>
        </Modal>
      </If>

      <If when={kind() === "modeSwitch"}>
        <Modal
          open
          testID="settings-mode-dialog"
          title={
            modeProgress()
              ? "Switching sync mode…"
              : modeTarget() === "mirror"
                ? "Download everything to this folder?"
                : "Switch to on-demand placeholders?"
          }
          width={460}
          onClose={
            modeProgress()
              ? undefined
              : () => dialogs.actions.cancelModeSwitch()
          }
          actions={
            modeProgress() ? undefined : (
              <View style={{ flexDirection: "row", gap: spacing.sm }}>
                <Button
                  testID="settings-mode-confirm"
                  label="Switch mode"
                  onPress={() => dialogs.actions.confirmModeSwitch()}
                />
                <Button
                  testID="settings-mode-cancel"
                  label="Cancel"
                  tone="secondary"
                  onPress={() => dialogs.actions.cancelModeSwitch()}
                />
              </View>
            )
          }
        >
          <If when={!modeProgress() && modeTarget() === "mirror"}>
            <Typography variant="body" tone="muted">
              Switching to mirror materializes every file in your sync folder.
              Files already on disk are kept; the rest download from Drive once.
              Your Drive is never deleted.
            </Typography>
          </If>
          <If when={!modeProgress() && modeTarget() === "placeholders"}>
            <Typography variant="body" tone="muted">
              Files in your sync folder become placeholders at ~0 bytes. Content
              stays on Drive; opening a file fetches it on demand and the local
              cache is capped (LRU eviction). Nothing is deleted from Drive.
            </Typography>
          </If>
          <If when={modeProgress()}>
            <StatusDot tone="accent" label="Switching…" />
          </If>
          <If when={dialogs.errors.mode}>
            <Typography variant="caption" tone="danger">
              {`Could not switch mode: ${dialogs.errors.mode ?? ""}`}
            </Typography>
          </If>
        </Modal>
      </If>

      <If when={kind() === "folder"}>
        <Modal
          open
          testID="settings-folder-dialog"
          title="Change sync folder"
          width={460}
          onClose={folderProgress() ? undefined : cancelFolder}
          actions={
            folderProgress() ? undefined : (
              <View style={{ flexDirection: "row", gap: spacing.sm }}>
                <Button
                  testID="settings-folder-save"
                  label="Change folder"
                  disabled={dialogs.rootLocked}
                  onPress={submitFolder}
                />
                <Button
                  testID="settings-folder-cancel"
                  label="Cancel"
                  tone="secondary"
                  onPress={cancelFolder}
                />
              </View>
            )
          }
        >
          <If when={folderProgress()}>
            <StatusDot
              tone="accent"
              label="Restarting the sync engine in the new folder…"
            />
          </If>
          <If when={!folderProgress()}>
            <Typography variant="body" tone="muted">
              The engine restarts in the new folder. Files already synced stay
              where they are; the new folder starts empty and syncs from Drive.
            </Typography>
            <View style={{ gap: spacing.xxs }}>
              <Typography variant="label">Folder path</Typography>
              <FolderInput
                value={folderValue()}
                onChange={(value) => {
                  folderDraft.set(value);
                  if (folderValidationError() !== "")
                    folderValidationError.set("");
                }}
                onSubmit={submitFolder}
                invalid={folderError() !== ""}
                disabled={dialogs.rootLocked}
              />
              <Typography variant="caption" tone="muted">
                An existing folder; it is created on disk if missing.
              </Typography>
            </View>
            <If when={dialogs.rootLocked}>
              <Typography variant="caption" tone="warning">
                {lockedMessage()}
              </Typography>
            </If>
          </If>
          <If when={folderError()}>
            <Typography variant="caption" tone="danger">
              {folderError()}
            </Typography>
          </If>
        </Modal>
      </If>
    </View>
  );
};
