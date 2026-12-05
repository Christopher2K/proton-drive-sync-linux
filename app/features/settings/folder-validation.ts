import * as v from "valibot";

/** Copy used when the entered folder is unusable. */
export const INVALID_FOLDER_MESSAGE = "Enter a valid folder path.";

/** Copy used when PDS_SYNC_ROOT fixes the sync folder. */
export const DEFAULT_ROOT_LOCKED_MESSAGE =
  "The sync folder is fixed by PDS_SYNC_ROOT in this environment.";

const hasControlCharacter = (value: string) =>
  Array.from(value).some((character) => {
    const code = character.codePointAt(0) ?? 0;
    return code < 0x20 || code === 0x7f;
  });

const folderPathSchema = v.pipe(
  v.string(),
  v.trim(),
  v.minLength(1, INVALID_FOLDER_MESSAGE),
  v.maxLength(4096, INVALID_FOLDER_MESSAGE),
  v.check((value) => !hasControlCharacter(value), INVALID_FOLDER_MESSAGE),
);

/** Options that affect front-end folder validation. */
export type FolderValidationOptions = {
  /** The folder the engine currently uses. */
  currentRoot?: string;
  /** Whether PDS_SYNC_ROOT fixes the folder. */
  locked?: boolean;
  /** Explanation shown for a locked folder. */
  lockedMessage?: string;
};

/** A validated folder, or the message to show under the field. */
export type FolderValidation =
  | { ok: true; root: string }
  | { ok: false; message: string };

/**
 * Validates the folder draft without touching the filesystem. Existence,
 * file-vs-directory, and persistence failures stay with the caller/native
 * layer and arrive through `SettingsErrors.folder`.
 */
export const validateFolderPath = (
  value: string,
  options: FolderValidationOptions = {},
): FolderValidation => {
  if (options.locked) {
    return {
      ok: false,
      message: options.lockedMessage ?? DEFAULT_ROOT_LOCKED_MESSAGE,
    };
  }

  const result = v.safeParse(folderPathSchema, value);
  if (!result.success) {
    return {
      ok: false,
      message: result.issues[0]?.message ?? INVALID_FOLDER_MESSAGE,
    };
  }

  return { ok: true, root: result.output };
};
