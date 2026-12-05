import { signal } from "nsh";

/**
 * Feature-local dialog state. It lives outside the page so a Settings dialog
 * survives navigation, as the migration plan requires.
 */
export const folderDialogOpen = signal(false);

/** The folder being edited; null means "not initialized for this dialog". */
export const folderDraft = signal<string | null>(null);

/** Front-end validation text for the folder draft. */
export const folderValidationError = signal("");

/** Opens the change-folder dialog with the current root in the draft. */
export const openFolderDialog = (root: string) => {
  folderDraft.set(root);
  folderValidationError.set("");
  folderDialogOpen.set(true);
};

/** Closes the change-folder dialog and clears its draft state. */
export const closeFolderDialog = () => {
  folderDialogOpen.set(false);
  folderDraft.set(null);
  folderValidationError.set("");
};

/** Resets all feature-local Settings dialog state (used after navigation). */
export const resetSettingsDialogs = () => {
  closeFolderDialog();
};
