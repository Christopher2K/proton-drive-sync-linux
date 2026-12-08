import * as v from "valibot";

/** A checked decode result; failures carry a readable issue summary. */
export type DecodeResult<T> =
  | { ok: true; value: T }
  | { ok: false; message: string };

/** The payload kind of a native engine event. */
export const engineEventKind = {
  starting: "starting",
  update: "update",
  snapshot: "snapshot",
  stopped: "stopped",
  retry: "retry",
  retryExhausted: "retryExhausted",
} as const;

/** The payload kind of a native engine event. */
export type EngineEventKind =
  (typeof engineEventKind)[keyof typeof engineEventKind];

/** Sync mode accepted by `SetMode`. */
export const syncMode = {
  mirror: "mirror",
  placeholders: "placeholders",
} as const;

/** Sync mode accepted by `SetMode`. */
export type SyncMode = (typeof syncMode)[keyof typeof syncMode];

const decimalString = v.pipe(
  v.string(),
  v.regex(/^(?:0|[1-9]\d*)$/, "expected a decimal integer string"),
);

const count = v.pipe(v.number(), v.integer(), v.minValue(0));
const sequence = v.pipe(v.number(), v.integer(), v.minValue(0));

/** One terminally-errored upload from the inbox. */
export const erroredItemSchema = v.object({
  path: v.string(),
  error: v.string(),
});

/** One terminally-errored upload from the inbox. */
export type ErroredItem = v.InferOutput<typeof erroredItemSchema>;

/** A decoded legacy update forwarded by `pds-native`. */
export const updatePayloadSchema = v.object({
  update: v.string(),
  email: v.optional(v.nullable(v.string())),
  url: v.optional(v.nullable(v.string())),
  userCode: v.optional(v.nullable(v.string())),
  error: v.optional(v.nullable(v.string())),
  reason: v.optional(v.nullable(v.string())),
  state: v.optional(v.nullable(v.string())),
  syncedNodes: v.optional(v.nullable(count)),
  dirtyNodes: v.optional(v.nullable(count)),
  queuedTombstones: v.optional(v.nullable(count)),
  erroredNodes: v.optional(v.nullable(count)),
  conflictedNodes: v.optional(v.nullable(count)),
  mode: v.optional(v.nullable(v.string())),
  cacheCap: v.optional(v.nullable(decimalString)),
  cacheUsed: v.optional(v.nullable(decimalString)),
  needsSignIn: v.optional(v.nullable(v.boolean())),
  sidecarUnavailable: v.optional(v.nullable(v.boolean())),
  instance: v.optional(v.nullable(v.string())),
  seq: v.optional(v.nullable(decimalString)),
  atUnix: v.optional(v.nullable(count)),
  kind: v.optional(v.nullable(v.string())),
  path: v.optional(v.nullable(v.string())),
  detail: v.optional(v.nullable(v.string())),
  conflicts: v.optional(v.nullable(v.array(v.string()))),
  errored: v.optional(v.nullable(v.array(erroredItemSchema))),
  pending: v.optional(v.nullable(v.array(v.string()))),
});

/** A decoded legacy update forwarded by `pds-native`. */
export type UpdatePayload = v.InferOutput<typeof updatePayloadSchema>;

/** Authority state from a snapshot. */
export const snapshotAuthSchema = v.object({
  state: v.string(),
  email: v.optional(v.nullable(v.string())),
  loginUrl: v.optional(v.nullable(v.string())),
  userCode: v.optional(v.nullable(v.string())),
  error: v.optional(v.nullable(v.string())),
});

/** Authority state from a snapshot. */
export type SnapshotAuth = v.InferOutput<typeof snapshotAuthSchema>;

/** Status from a snapshot; counts and byte fields stay decimal strings. */
export const snapshotStatusSchema = v.object({
  state: v.string(),
  mode: v.string(),
  cacheCap: v.optional(v.nullable(decimalString)),
  cacheUsed: decimalString,
  needsSignIn: v.boolean(),
  sidecarUnavailable: v.boolean(),
  syncedNodes: decimalString,
  dirtyNodes: decimalString,
  queuedTombstones: decimalString,
  erroredNodes: decimalString,
  conflictedNodes: decimalString,
});

/** Status from a snapshot; counts and byte fields stay decimal strings. */
export type SnapshotStatus = v.InferOutput<typeof snapshotStatusSchema>;

/** Inbox from a snapshot; every list is replace-only. */
export const snapshotInboxSchema = v.object({
  conflicts: v.array(v.string()),
  errored: v.array(erroredItemSchema),
  pending: v.optional(v.array(v.string()), []),
});

/** Inbox from a snapshot; every list is replace-only. */
export type SnapshotInbox = v.InferOutput<typeof snapshotInboxSchema>;

/** Lifecycle notices from a snapshot. */
export const snapshotLifecycleSchema = v.object({
  engineStarted: v.boolean(),
  layoutMigrated: v.boolean(),
  mountError: v.optional(v.nullable(v.string())),
  fatal: v.optional(v.nullable(v.string())),
});

/** Lifecycle notices from a snapshot. */
export type SnapshotLifecycle = v.InferOutput<typeof snapshotLifecycleSchema>;

/** An authoritative engine snapshot. */
export const snapshotSchema = v.object({
  protocol: count,
  instance: v.string(),
  seq: decimalString,
  phase: v.string(),
  auth: snapshotAuthSchema,
  status: v.optional(v.nullable(snapshotStatusSchema)),
  inbox: snapshotInboxSchema,
  lifecycle: snapshotLifecycleSchema,
});

/** An authoritative engine snapshot. */
export type Snapshot = v.InferOutput<typeof snapshotSchema>;

/** What a `starting` event names. */
export const startingInfoSchema = v.object({
  binary: v.string(),
  source: v.string(),
  root: v.string(),
  socket: v.string(),
});

/** What a `starting` event names. */
export type StartingInfo = v.InferOutput<typeof startingInfoSchema>;

/** What a `stopped` event names. */
export const stopInfoSchema = v.object({
  reason: v.string(),
  intentional: v.boolean(),
  code: v.optional(v.nullable(v.number())),
  signal: v.optional(v.nullable(v.string())),
  stderr: v.string(),
  error: v.optional(v.nullable(v.string())),
});

/** What a `stopped` event names. */
export type StopInfo = v.InferOutput<typeof stopInfoSchema>;

/** What a `retry` event names. */
export const retryInfoSchema = v.object({
  attempt: count,
  maxAttempts: count,
  delayMs: count,
  error: v.optional(v.nullable(v.string())),
});

/** What a `retry` event names. */
export type RetryInfo = v.InferOutput<typeof retryInfoSchema>;

/** One native engine event. */
export const engineEventSchema = v.object({
  generation: sequence,
  seq: sequence,
  kind: v.picklist([
    engineEventKind.starting,
    engineEventKind.update,
    engineEventKind.snapshot,
    engineEventKind.stopped,
    engineEventKind.retry,
    engineEventKind.retryExhausted,
  ]),
  starting: v.optional(v.nullable(startingInfoSchema)),
  update: v.optional(v.nullable(updatePayloadSchema)),
  snapshot: v.optional(v.nullable(snapshotSchema)),
  stop: v.optional(v.nullable(stopInfoSchema)),
  retry: v.optional(v.nullable(retryInfoSchema)),
  error: v.optional(v.nullable(v.string())),
});

/** One native engine event. */
export type NativeEngineEvent = v.InferOutput<typeof engineEventSchema>;

/** Result of a manual engine start. */
export const startResultSchema = v.object({
  generation: sequence,
  binary: v.optional(v.nullable(v.string())),
  root: v.string(),
  socket: v.string(),
  pid: v.optional(v.nullable(v.number())),
});

/** Result of a manual engine start. */
export type StartResult = v.InferOutput<typeof startResultSchema>;

/** The native supervisor state for an initial read. */
export const supervisorSnapshotSchema = v.object({
  generation: sequence,
  phase: v.string(),
  binary: v.optional(v.nullable(v.string())),
  root: v.optional(v.nullable(v.string())),
  socket: v.optional(v.nullable(v.string())),
  pid: v.optional(v.nullable(v.number())),
  retryAttempt: count,
  retryMax: count,
  stderrTail: v.string(),
  lastError: v.optional(v.nullable(v.string())),
});

/** The native supervisor state for an initial read. */
export type SupervisorSnapshot = v.InferOutput<typeof supervisorSnapshotSchema>;

const issueMessage = (issue: v.BaseIssue<unknown>): string => {
  const path = issue.path
    ?.map((item) => String(item.key))
    .filter((key) => key.length > 0)
    .join(".");
  return path ? `${path}: ${issue.message}` : issue.message;
};

const decode = <T>(
  schema: v.GenericSchema<unknown, T>,
  value: unknown,
): DecodeResult<T> => {
  const result = v.safeParse(schema, value);
  if (result.success) return { ok: true, value: result.output };
  return {
    ok: false,
    message: result.issues.map(issueMessage).join("; "),
  };
};

/** Checks one native engine event, including its nested payload. */
export const decodeEngineEvent = (value: unknown) =>
  decode(engineEventSchema, value);

/** Checks one legacy update payload. */
export const decodeUpdate = (value: unknown) =>
  decode(updatePayloadSchema, value);

/** Checks one authoritative snapshot. */
export const decodeSnapshot = (value: unknown) => decode(snapshotSchema, value);

/** Checks a manual start result. */
export const decodeStartResult = (value: unknown) =>
  decode(startResultSchema, value);

/** Checks a supervisor state read. */
export const decodeSupervisorSnapshot = (value: unknown) =>
  decode(supervisorSnapshotSchema, value);
