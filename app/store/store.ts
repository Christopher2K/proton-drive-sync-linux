import { batch, signal } from "nsh";
import { initialState } from "./initial";
import { reduce } from "./reducer";
import type { AppAction, AppState, Dispatch } from "./types";

const sessionSignal = signal(initialState.session);
const engineSignal = signal(initialState.engine);
const activitySignal = signal(initialState.activity);
const inboxSignal = signal(initialState.inbox);
const preferencesSignal = signal(initialState.preferences);

/** Reads all slices as one state object. */
export const getState = (): AppState => ({
  session: sessionSignal(),
  engine: engineSignal(),
  activity: activitySignal(),
  inbox: inboxSignal(),
  preferences: preferencesSignal(),
});

/** Reads one derived value from the current state. */
export const select = <T>(selector: (state: AppState) => T): T =>
  selector(getState());

/**
 * Applies one action and updates only the slices whose identity changed,
 * inside a single batch.
 */
export const dispatch: Dispatch = (action: AppAction): AppState => {
  const current = getState();
  const next = reduce(current, action);
  if (next === current) return current;

  batch(() => {
    if (next.session !== current.session) sessionSignal.set(next.session);
    if (next.engine !== current.engine) engineSignal.set(next.engine);
    if (next.activity !== current.activity) activitySignal.set(next.activity);
    if (next.inbox !== current.inbox) inboxSignal.set(next.inbox);
    if (next.preferences !== current.preferences) {
      preferencesSignal.set(next.preferences);
    }
  });
  return next;
};
