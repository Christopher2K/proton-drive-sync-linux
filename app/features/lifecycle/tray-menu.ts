import {
  type TrayCommand,
  type TrayMenuEntry,
  trayMenu,
  trayTooltip,
} from "@app/store/selectors";
import { select } from "@app/store/store";

/**
 * The tray is a view of the same store state as the window: the shared status
 * selector decides which commands are live, so a late engine status disables
 * Pause instead of inventing one.
 */
export type { TrayCommand, TrayMenuEntry };

/** The current tray rows, derived from the store. */
export const trayMenuModel = (): readonly TrayMenuEntry[] => select(trayMenu);

/** The tooltip shared with the status badge. */
export const trayTooltipModel = (): string => select(trayTooltip);
