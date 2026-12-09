import type {
  NativeEngineEvent,
  Snapshot,
  SnapshotAuth,
  SnapshotStatus,
  StopInfo,
  SyncMode,
  UpdatePayload,
} from "@app/features/engine/protocol";
import type {
  ActivityItem,
  AppAction,
  AppPhase,
  AppState,
  EngineSlice,
  EngineStatus,
  InboxState,
  LoginState,
  PreferencesState,
  RetryState,
  SessionState,
  SessionTransition,
  ShellPage,
} from "./types";

/** The activity feed's hard cap. */
export const ACTIVITY_LIMIT = 500;

/** Normalizes an engine mode; unknown values keep the safe default. */
export const normalizeMode = (value: string | null | undefined): SyncMode =>
  value === "mirror" ? "mirror" : "placeholders";

/** Normalizes an engine state to the lowercase wire form. */
export const normalizeEngineState = (value: string | null | undefined) =>
  value === "Running"
    ? "running"
    : value === "Paused"
      ? "paused"
      : value === "GuardPaused"
        ? "guard-paused"
        : (value ?? "");

const countString = (value: number | null | undefined): string =>
  String(value ?? 0);

/** Compares two non-negative decimal strings without losing precision. */
export const compareDecimal = (a: string, b: string): number => {
  const left = a.replace(/^0+(?=\d)/, "");
  const right = b.replace(/^0+(?=\d)/, "");
  if (left.length !== right.length) return left.length < right.length ? -1 : 1;
  return left === right ? 0 : left < right ? -1 : 1;
};

const statusFromSnapshot = (status: SnapshotStatus): EngineStatus => ({
  state: normalizeEngineState(status.state),
  mode: normalizeMode(status.mode),
  cacheCap: status.cacheCap ?? null,
  cacheUsed: status.cacheUsed,
  syncedNodes: status.syncedNodes,
  dirtyNodes: status.dirtyNodes,
  queuedTombstones: status.queuedTombstones,
  erroredNodes: status.erroredNodes,
  conflictedNodes: status.conflictedNodes,
  needsSignIn: status.needsSignIn,
  sidecarUnavailable: status.sidecarUnavailable,
});

const statusFromUpdate = (update: UpdatePayload): EngineStatus => ({
  state: normalizeEngineState(update.state),
  mode: normalizeMode(update.mode),
  cacheCap: update.cacheCap ?? null,
  cacheUsed: update.cacheUsed ?? "0",
  syncedNodes: countString(update.syncedNodes),
  dirtyNodes: countString(update.dirtyNodes),
  queuedTombstones: countString(update.queuedTombstones),
  erroredNodes: countString(update.erroredNodes),
  conflictedNodes: countString(update.conflictedNodes),
  needsSignIn: update.needsSignIn ?? false,
  sidecarUnavailable: update.sidecarUnavailable ?? false,
});

const sameStatus = (a: EngineStatus | null, b: EngineStatus | null) =>
  a === b ||
  (a !== null &&
    b !== null &&
    a.state === b.state &&
    a.mode === b.mode &&
    a.cacheCap === b.cacheCap &&
    a.cacheUsed === b.cacheUsed &&
    a.syncedNodes === b.syncedNodes &&
    a.dirtyNodes === b.dirtyNodes &&
    a.queuedTombstones === b.queuedTombstones &&
    a.erroredNodes === b.erroredNodes &&
    a.conflictedNodes === b.conflictedNodes &&
    a.needsSignIn === b.needsSignIn &&
    a.sidecarUnavailable === b.sidecarUnavailable);

const sameStop = (a: StopInfo | null, b: StopInfo | null) =>
  a === b ||
  (a !== null &&
    b !== null &&
    a.reason === b.reason &&
    a.intentional === b.intentional &&
    a.code === b.code &&
    a.signal === b.signal &&
    a.stderr === b.stderr &&
    a.error === b.error);

const sameRetry = (a: RetryState | null, b: RetryState | null) =>
  a === b ||
  (a !== null &&
    b !== null &&
    a.attempt === b.attempt &&
    a.maxAttempts === b.maxAttempts &&
    a.delayMs === b.delayMs &&
    a.error === b.error &&
    a.pending === b.pending &&
    a.exhausted === b.exhausted);

const sameStringArray = (a: readonly string[], b: readonly string[]) =>
  a.length === b.length && a.every((value, index) => value === b[index]);

const sameInbox = (a: InboxState, b: InboxState) =>
  a === b ||
  (sameStringArray(a.conflicts, b.conflicts) &&
    a.errored.length === b.errored.length &&
    a.errored.every(
      (item, index) =>
        item.path === b.errored[index]?.path &&
        item.error === b.errored[index]?.error,
    ) &&
    sameStringArray(a.pending, b.pending));

const samePreferences = (a: PreferencesState, b: PreferencesState) =>
  a === b ||
  (a.root === b.root &&
    a.effectiveMode === b.effectiveMode &&
    a.cacheCap === b.cacheCap &&
    a.cacheCapKnown === b.cacheCapKnown &&
    a.autostartEnabled === b.autostartEnabled &&
    a.autostartError === b.autostartError);

const sameLogin = (a: LoginState, b: LoginState) => {
  if (a === b || a.kind !== b.kind) return a === b;
  switch (a.kind) {
    case "idle":
    case "waiting":
      return true;
    case "url":
      return b.kind === "url" && a.url === b.url && a.userCode === b.userCode;
    case "failed":
      return b.kind === "failed" && a.error === b.error;
  }
};

const sameTransition = (a: SessionTransition, b: SessionTransition) => {
  if (a === b || a.kind !== b.kind) return a === b;
  switch (a.kind) {
    case "none":
      return true;
    case "signOut":
      return b.kind === "signOut" && a.stage === b.stage;
    case "modeSwitch":
      return b.kind === "modeSwitch" && a.stage === b.stage && a.to === b.to;
    case "folderChange":
      return (
        b.kind === "folderChange" && a.stage === b.stage && a.root === b.root
      );
  }
};

const sameSession = (a: SessionState, b: SessionState) =>
  a === b ||
  (a.phase === b.phase &&
    a.email === b.email &&
    a.fatal === b.fatal &&
    a.page === b.page &&
    sameLogin(a.login, b.login) &&
    sameTransition(a.transition, b.transition));

const sameEngine = (a: EngineSlice, b: EngineSlice) =>
  a === b ||
  (a.generation === b.generation &&
    a.nativeSeq === b.nativeSeq &&
    a.instance === b.instance &&
    a.protocolSeq === b.protocolSeq &&
    sameStatus(a.status, b.status) &&
    sameRetry(a.retry, b.retry) &&
    sameStop(a.stop, b.stop) &&
    a.layoutMigrated === b.layoutMigrated &&
    a.mountError === b.mountError &&
    a.engineStarted === b.engineStarted);

const sameActivity = (a: readonly ActivityItem[], b: readonly ActivityItem[]) =>
  a === b ||
  (a.length === b.length &&
    a.every(
      (item, index) =>
        item.atUnix === b[index]?.atUnix &&
        item.kind === b[index]?.kind &&
        item.path === b[index]?.path &&
        item.detail === b[index]?.detail,
    ));

const pack = (
  state: AppState,
  session: SessionState,
  engine: EngineSlice,
  activity: ActivityItem[],
  inbox: InboxState,
  preferences: PreferencesState,
): AppState => {
  if (
    sameSession(state.session, session) &&
    sameEngine(state.engine, engine) &&
    sameActivity(state.activity, activity) &&
    sameInbox(state.inbox, inbox) &&
    samePreferences(state.preferences, preferences)
  ) {
    return state;
  }
  return { session, engine, activity, inbox, preferences };
};

const clearTransitions = (transition: SessionTransition): SessionTransition =>
  transition.kind === "modeSwitch" || transition.kind === "folderChange"
    ? { kind: "none" }
    : transition;

const phaseFromSnapshot = (phase: string, current: AppPhase): AppPhase => {
  switch (phase) {
    case "starting":
      return "starting";
    case "login":
      return "needsLogin";
    case "running":
      return "running";
    case "failed":
    case "stopped":
      return "failed";
    default:
      return current;
  }
};

const loginFromSnapshot = (auth: SnapshotAuth): LoginState => {
  switch (auth.state) {
    case "login_pending":
      return auth.loginUrl
        ? {
            kind: "url",
            url: auth.loginUrl,
            userCode: auth.userCode ?? "",
          }
        : { kind: "waiting" };
    case "login_failed":
      return { kind: "failed", error: auth.error ?? "Sign-in failed" };
    default:
      return { kind: "idle" };
  }
};

const navigateOnStart = (
  session: SessionState,
  previousPhase: AppPhase,
  nextPhase: AppPhase,
): ShellPage => {
  const automatic =
    previousPhase === "starting" || previousPhase === "needsLogin";
  if (
    nextPhase === "running" &&
    automatic &&
    session.transition.kind === "none"
  ) {
    return "overview";
  }
  return session.page;
};

const missingStatus = {
  status: null,
  layoutMigrated: false,
  mountError: null,
  engineStarted: false,
} as const;

/** Fences a native event by generation and native sequence. */
export const fenceNativeEvent = (
  engine: EngineSlice,
  event: NativeEngineEvent,
): { accepted: boolean; engine: EngineSlice } => {
  if (event.generation < engine.generation) {
    return { accepted: false, engine };
  }
  if (event.generation === engine.generation) {
    if (event.seq <= engine.nativeSeq) return { accepted: false, engine };
    return {
      accepted: true,
      engine: { ...engine, nativeSeq: event.seq },
    };
  }
  if (event.kind !== "starting") return { accepted: false, engine };
  return {
    accepted: true,
    engine: {
      ...engine,
      generation: event.generation,
      nativeSeq: event.seq,
    },
  };
};

const observeProtocol = (
  engine: EngineSlice,
  update: UpdatePayload,
): { accepted: boolean; engine: EngineSlice } => {
  const instance = update.instance ?? null;
  const seq = update.seq ?? null;
  if (instance === null) return { accepted: true, engine };
  if (engine.instance === null) {
    return {
      accepted: true,
      engine: { ...engine, instance, protocolSeq: seq },
    };
  }
  if (instance !== engine.instance) {
    return {
      accepted: true,
      engine: {
        ...engine,
        instance,
        protocolSeq: seq,
        ...missingStatus,
      },
    };
  }
  if (
    seq !== null &&
    engine.protocolSeq !== null &&
    compareDecimal(seq, engine.protocolSeq) <= 0
  ) {
    return { accepted: false, engine };
  }
  return {
    accepted: true,
    engine: {
      ...engine,
      protocolSeq: seq ?? engine.protocolSeq,
    },
  };
};

const resetProtocol = (engine: EngineSlice): EngineSlice => ({
  ...engine,
  ...missingStatus,
});

const applyUpdateToEngine = (
  engine: EngineSlice,
  update: UpdatePayload,
): EngineSlice => {
  switch (update.update) {
    case "AuthRequired":
    case "AuthOk":
    case "SignedOut":
    case "ModeSwitched":
      return resetProtocol(engine);
    case "EngineStarted":
      return {
        ...engine,
        engineStarted: true,
        retry: null,
      };
    case "LayoutMigrated":
      return { ...engine, layoutMigrated: true };
    case "MountUnavailable":
      return { ...engine, mountError: update.error ?? null };
    case "Status":
      return { ...engine, status: statusFromUpdate(update) };
    default:
      return engine;
  }
};

const reduceEngine = (
  engine: EngineSlice,
  event: NativeEngineEvent,
): EngineSlice => {
  switch (event.kind) {
    case "starting":
      return {
        ...engine,
        ...missingStatus,
        instance: null,
        protocolSeq: null,
        retry: engine.retry
          ? {
              ...engine.retry,
              pending: false,
              exhausted: false,
            }
          : null,
        stop: null,
      };
    case "update":
      return event.update ? applyUpdateToEngine(engine, event.update) : engine;
    case "snapshot": {
      const snapshot = event.snapshot;
      if (!snapshot) return engine;
      return {
        ...engine,
        instance: snapshot.instance,
        protocolSeq: snapshot.seq,
        status: snapshot.status ? statusFromSnapshot(snapshot.status) : null,
        layoutMigrated: snapshot.lifecycle.layoutMigrated,
        mountError: snapshot.lifecycle.mountError ?? null,
        engineStarted: snapshot.lifecycle.engineStarted,
      };
    }
    case "stopped": {
      const stop = event.stop ?? null;
      return {
        ...engine,
        stop,
        engineStarted: false,
        retry: stop?.intentional ? null : engine.retry,
      };
    }
    case "retry": {
      const retry = event.retry;
      if (!retry) return engine;
      return {
        ...engine,
        retry: {
          attempt: retry.attempt,
          maxAttempts: retry.maxAttempts,
          delayMs: retry.delayMs,
          error: retry.error ?? null,
          pending: true,
          exhausted: false,
        },
      };
    }
    case "retryExhausted":
      return {
        ...engine,
        retry: {
          attempt: engine.retry?.attempt ?? 0,
          maxAttempts: engine.retry?.maxAttempts ?? 0,
          delayMs: 0,
          error: event.error ?? engine.retry?.error ?? null,
          pending: false,
          exhausted: true,
        },
      };
  }
};

const applySnapshotToSession = (
  session: SessionState,
  snapshot: Snapshot,
  email: string,
): SessionState => {
  const previousPhase = session.phase;
  const phase = phaseFromSnapshot(snapshot.phase, session.phase);
  let transition =
    phase === "starting"
      ? session.transition
      : clearTransitions(session.transition);
  if (snapshot.auth.state === "signed_out") {
    transition = { kind: "none" };
  }
  const next: SessionState = {
    ...session,
    phase,
    email,
    login: loginFromSnapshot(snapshot.auth),
    fatal: snapshot.lifecycle.fatal ?? "",
    page:
      snapshot.auth.state === "signed_out"
        ? "overview"
        : navigateOnStart(session, previousPhase, phase),
    transition,
  };
  return sameSession(session, next) ? session : next;
};

const applyUpdateToSession = (
  session: SessionState,
  update: UpdatePayload,
): SessionState => {
  const next = (partial: Partial<SessionState>): SessionState => {
    const candidate = { ...session, ...partial };
    return sameSession(session, candidate) ? session : candidate;
  };

  switch (update.update) {
    case "AuthRequired":
      return next({
        phase: "needsLogin",
        email: "",
        login: { kind: "idle" },
        fatal: "",
        page: "overview",
        transition: { kind: "none" },
      });
    case "AuthOk":
      return next({
        phase: "starting",
        email: update.email ?? "",
        login: { kind: "idle" },
        fatal: "",
        transition: { kind: "none" },
      });
    case "LoginStarted":
      return next({
        phase: "needsLogin",
        login: { kind: "waiting" },
      });
    case "LoginUrl":
      return next({
        phase: "needsLogin",
        login: {
          kind: "url",
          url: update.url ?? "",
          userCode: update.userCode ?? "",
        },
      });
    case "LoginFailed":
      return next({
        phase: "needsLogin",
        login: {
          kind: "failed",
          error: update.error ?? "Sign-in failed",
        },
      });
    case "EngineStarted": {
      const page = navigateOnStart(session, session.phase, "running");
      return next({
        phase: "running",
        fatal: "",
        page,
        transition: clearTransitions(session.transition),
      });
    }
    case "SignedOut":
      return next({
        phase: "needsLogin",
        email: "",
        login: { kind: "idle" },
        fatal: "",
        page: "overview",
        transition: { kind: "none" },
      });
    case "ModeSwitched": {
      const to =
        update.mode === "mirror" || update.mode === "placeholders"
          ? update.mode
          : session.transition.kind === "modeSwitch"
            ? session.transition.to
            : null;
      const transition: SessionTransition = to
        ? { kind: "modeSwitch", stage: "inProgress", to }
        : { kind: "none" };
      return next({
        phase: "starting",
        transition,
      });
    }
    case "Failed":
      return next({
        phase: "failed",
        fatal: update.error ?? session.fatal,
        transition: { kind: "none" },
      });
    case "Exited":
      return session;
    default:
      return session;
  }
};

const reduceSessionEvent = (
  session: SessionState,
  event: NativeEngineEvent,
): SessionState => {
  switch (event.kind) {
    case "starting":
      return session;
    case "update":
      return event.update
        ? applyUpdateToSession(session, event.update)
        : session;
    case "snapshot": {
      const snapshot = event.snapshot;
      if (!snapshot) return session;
      const email =
        snapshot.auth.state === "signed_in" ? (snapshot.auth.email ?? "") : "";
      return applySnapshotToSession(session, snapshot, email);
    }
    case "stopped": {
      const stop = event.stop;
      if (!stop) return session;
      if (stop.intentional) {
        // A folder change deliberately stops the old process before starting
        // the new one. Keep its progress visible; it settles on the new
        // EngineStarted (or a genuine failure), never on this stop.
        if (
          session.transition.kind === "folderChange" &&
          session.transition.stage === "inProgress"
        ) {
          return session;
        }
        return session.transition.kind === "none"
          ? session
          : { ...session, transition: clearTransitions(session.transition) };
      }
      const fatal =
        session.phase === "failed" && session.fatal !== ""
          ? session.fatal
          : (stop.error ??
            stop.stderr ??
            `Sync engine stopped unexpectedly (${stop.reason})`);
      const candidate: SessionState = {
        ...session,
        phase: "failed",
        fatal,
        transition: { kind: "none" },
      };
      return sameSession(session, candidate) ? session : candidate;
    }
    case "retry":
      return session.phase === "failed"
        ? session
        : { ...session, phase: "failed", transition: { kind: "none" } };
    case "retryExhausted": {
      const candidate: SessionState = {
        ...session,
        phase: "failed",
        transition: { kind: "none" },
      };
      return sameSession(session, candidate) ? session : candidate;
    }
  }
};

const reduceActivity = (
  activity: ActivityItem[],
  event: NativeEngineEvent,
  previousInstance: string | null,
): ActivityItem[] => {
  if (event.kind === "starting") {
    return activity.length === 0 ? activity : [];
  }
  if (
    event.kind === "snapshot" &&
    event.snapshot &&
    previousInstance !== null &&
    event.snapshot.instance !== previousInstance
  ) {
    return activity.length === 0 ? activity : [];
  }
  if (event.kind !== "update" || !event.update) return activity;

  const instanceChanged =
    event.update.instance != null &&
    previousInstance !== null &&
    event.update.instance !== previousInstance;
  const current = instanceChanged ? [] : activity;
  switch (event.update.update) {
    case "Activity": {
      const item: ActivityItem = {
        atUnix: event.update.atUnix ?? 0,
        kind: event.update.kind ?? "",
        path: event.update.path ?? "",
        detail: event.update.detail ?? "",
      };
      return [item, ...current].slice(0, ACTIVITY_LIMIT);
    }
    case "SignedOut":
      return current.length === 0 ? current : [];
    default:
      return current;
  }
};

const clearInbox = (inbox: InboxState): InboxState =>
  inbox.conflicts.length === 0 &&
  inbox.errored.length === 0 &&
  inbox.pending.length === 0
    ? inbox
    : { conflicts: [], errored: [], pending: [] };

const reduceInbox = (
  inbox: InboxState,
  event: NativeEngineEvent,
  previousInstance: string | null,
): InboxState => {
  if (event.kind === "starting") return clearInbox(inbox);
  if (event.kind === "snapshot" && event.snapshot) {
    const next: InboxState = {
      conflicts: [...event.snapshot.inbox.conflicts],
      errored: [...event.snapshot.inbox.errored],
      pending: [...event.snapshot.inbox.pending],
    };
    return sameInbox(inbox, next) ? inbox : next;
  }
  if (event.kind !== "update" || !event.update) return inbox;
  if (
    event.update.instance != null &&
    previousInstance !== null &&
    event.update.instance !== previousInstance &&
    event.update.update !== "Inbox"
  ) {
    return clearInbox(inbox);
  }
  switch (event.update.update) {
    case "Inbox": {
      const next: InboxState = {
        conflicts: [...(event.update.conflicts ?? [])],
        errored: [...(event.update.errored ?? [])],
        pending: [...(event.update.pending ?? [])],
      };
      return sameInbox(inbox, next) ? inbox : next;
    }
    case "AuthRequired":
    case "AuthOk":
    case "SignedOut":
    case "ModeSwitched":
      return clearInbox(inbox);
    default:
      return inbox;
  }
};

const reducePreferences = (
  preferences: PreferencesState,
  engine: EngineSlice,
): PreferencesState => {
  const status = engine.status;
  const next: PreferencesState = {
    ...preferences,
    effectiveMode: status?.mode ?? null,
    cacheCap: status?.cacheCap ?? null,
    cacheCapKnown: status !== null,
  };
  return samePreferences(preferences, next) ? preferences : next;
};

const reduceSessionAction = (
  session: SessionState,
  action: AppAction,
): SessionState => {
  const next = (candidate: SessionState) =>
    sameSession(session, candidate) ? session : candidate;

  switch (action.type) {
    case "navigate":
      return next({ ...session, page: action.page });
    case "session/signOutBegin":
      return session.phase === "running" && session.transition.kind === "none"
        ? next({
            ...session,
            transition: { kind: "signOut", stage: "confirming" },
          })
        : session;
    case "session/signOutCancel":
      return session.transition.kind === "signOut" &&
        session.transition.stage === "confirming"
        ? next({ ...session, transition: { kind: "none" } })
        : session;
    case "session/signOutConfirm":
      return session.transition.kind === "signOut" &&
        session.transition.stage === "confirming"
        ? next({
            ...session,
            transition: { kind: "signOut", stage: "inProgress" },
          })
        : session;
    case "session/modeSwitchBegin":
      return session.phase === "running" && session.transition.kind === "none"
        ? next({
            ...session,
            transition: {
              kind: "modeSwitch",
              stage: "confirming",
              to: action.mode,
            },
          })
        : session;
    case "session/modeSwitchCancel":
      return session.transition.kind === "modeSwitch" &&
        session.transition.stage === "confirming"
        ? next({ ...session, transition: { kind: "none" } })
        : session;
    case "session/modeSwitchConfirm":
      return session.transition.kind === "modeSwitch" &&
        session.transition.stage === "confirming"
        ? next({
            ...session,
            transition: {
              kind: "modeSwitch",
              stage: "inProgress",
              to: session.transition.to,
            },
          })
        : session;
    case "session/folderChangeBegin":
      return session.phase === "running" && session.transition.kind === "none"
        ? next({
            ...session,
            transition: {
              kind: "folderChange",
              stage: "confirming",
              root: action.root,
            },
          })
        : session;
    case "session/folderChangeCancel":
      return session.transition.kind === "folderChange" &&
        session.transition.stage === "confirming"
        ? next({ ...session, transition: { kind: "none" } })
        : session;
    case "session/folderChangeConfirm":
      return session.transition.kind === "folderChange" &&
        session.transition.stage === "confirming"
        ? next({
            ...session,
            transition: {
              kind: "folderChange",
              stage: "inProgress",
              root: session.transition.root,
            },
          })
        : session;
    case "session/folderChangeFailure":
      return session.transition.kind === "folderChange" &&
        session.transition.stage === "inProgress"
        ? next({
            ...session,
            transition: {
              kind: "folderChange",
              stage: "confirming",
              root: session.transition.root,
            },
          })
        : session;
    default:
      return session;
  }
};

const reducePreferencesAction = (
  preferences: PreferencesState,
  action: AppAction,
): PreferencesState => {
  const next = (candidate: PreferencesState) =>
    samePreferences(preferences, candidate) ? preferences : candidate;

  switch (action.type) {
    case "preferences/root":
      return next({ ...preferences, root: action.root });
    case "preferences/autostart":
      return next({
        ...preferences,
        autostartEnabled: action.enabled,
      });
    case "preferences/autostartError":
      return next({ ...preferences, autostartError: action.error });
    default:
      return preferences;
  }
};

/** Applies one engine event to the whole state. */
const reduceEngineEvent = (
  state: AppState,
  event: NativeEngineEvent,
): AppState => {
  const fenced = fenceNativeEvent(state.engine, event);
  if (!fenced.accepted) return state;

  let engine = fenced.engine;
  if (event.kind === "update" && event.update) {
    const observed = observeProtocol(engine, event.update);
    if (!observed.accepted) {
      return sameEngine(state.engine, observed.engine)
        ? state
        : { ...state, engine: observed.engine };
    }
    engine = observed.engine;
  }

  engine = reduceEngine(engine, event);
  const session = reduceSessionEvent(state.session, event);
  const activity = reduceActivity(state.activity, event, state.engine.instance);
  const inbox = reduceInbox(state.inbox, event, state.engine.instance);
  const preferences = reducePreferences(state.preferences, engine);
  return pack(state, session, engine, activity, inbox, preferences);
};

/** The pure root reducer. Identity is preserved when nothing changed. */
export const reduce = (state: AppState, action: AppAction): AppState => {
  if (action.type === "engine-event") {
    return reduceEngineEvent(state, action.event);
  }

  const session = reduceSessionAction(state.session, action);
  const preferences = reducePreferencesAction(state.preferences, action);
  return pack(
    state,
    session,
    state.engine,
    state.activity,
    state.inbox,
    preferences,
  );
};
