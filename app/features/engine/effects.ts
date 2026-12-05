import { dispatch as storeDispatch } from "@app/store/store";
import type { Dispatch } from "@app/store/types";
import type { EngineBridge } from "./bridge";
import type { StartResult } from "./protocol";

/** Options for mounting the engine subscription and process. */
export type EngineEffectsOptions = {
  /** Root override; the bridge uses its own default when null. */
  root?: string | null;

  /** Socket override; the bridge uses its own default when null. */
  socket?: string | null;
};

/** A mounted engine subscription and the generation it started. */
export type EngineEffectsHandle = {
  /** The start result once the process generation was requested. */
  readonly start: StartResult;

  /** Stops delivering events; explicit engine shutdown stays a quit action. */
  dispose: () => void;
};

/**
 * Subscribes to native events, then starts the engine, so the `starting`
 * event cannot be missed. Disposing unsubscribes once.
 */
export const mountEngineEffects = (
  bridge: EngineBridge,
  dispatch: Dispatch = storeDispatch,
  options: EngineEffectsOptions = {},
): EngineEffectsHandle => {
  let disposed = false;
  const unsubscribe = bridge.on((event) => {
    if (!disposed) dispatch({ type: "engine-event", event });
  });

  let started: StartResult;
  try {
    started = bridge.start(options.root ?? null, options.socket ?? null);
  } catch (error) {
    unsubscribe();
    throw error;
  }

  if (started.root !== "") {
    dispatch({ type: "preferences/root", root: started.root });
  }

  return {
    start: started,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      unsubscribe();
    },
  };
};
