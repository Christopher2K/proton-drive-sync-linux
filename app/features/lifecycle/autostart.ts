import { dispatch } from "@app/store/store";

/** The Linux autostart slice the shell needs. */
export type AutostartLinux = {
  /** Reads the canonical and legacy XDG entries without changing them. */
  autostartStatus(): { enabled: boolean };

  /** Enables or disables the canonical XDG entry. */
  setAutostart(enabled: boolean): { enabled: boolean };
};

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

/**
 * Reads the current autostart state without mutating files. Legacy MyGo
 * entries are reported but only migrated during the explicit cutover step.
 */
export const readAutostart = (linux: AutostartLinux): void => {
  try {
    const status = linux.autostartStatus();
    dispatch({ type: "preferences/autostart", enabled: status.enabled });
    dispatch({ type: "preferences/autostartError", error: "" });
  } catch (error) {
    dispatch({
      type: "preferences/autostartError",
      error: `Could not read start-at-login: ${messageOf(error)}`,
    });
  }
};

/** Enables or disables the canonical XDG autostart entry. */
export const setAutostart = (linux: AutostartLinux, enabled: boolean): void => {
  try {
    const status = linux.setAutostart(enabled);
    dispatch({ type: "preferences/autostart", enabled: status.enabled });
    dispatch({ type: "preferences/autostartError", error: "" });
  } catch (error) {
    dispatch({
      type: "preferences/autostartError",
      error: `Could not update start-at-login: ${messageOf(error)}`,
    });
  }
};
