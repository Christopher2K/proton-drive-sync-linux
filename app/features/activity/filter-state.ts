import { type ActivityFilter, activityFilter } from "@app/store/selectors";
import { signal } from "nsh";

/** The Activity filter kept across page switches inside the shell. */
export const activityFilterSignal = signal<ActivityFilter>(activityFilter.all);

/** Updates the persisted Activity filter. */
export const setActivityFilter = (filter: ActivityFilter): void => {
  activityFilterSignal.set(filter);
};

/** Restores the Activity filter to `All`. */
export const resetActivityFilter = (): void => {
  activityFilterSignal.set(activityFilter.all);
};
