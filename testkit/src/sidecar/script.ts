import { fileURLToPath } from "node:url";

export type FakeNode = {
  uid: string;
  parentUid: string | null;
  name: string;
  type: "file" | "folder";
  size: number | null;
  mtime: number | null;
  sha1: string | null;
  treeEventScopeId: string;
};

export type FakeNotification = {
  method: string;
  params?: unknown;
};

export type FakeRule = {
  /** Wait until this file exists before emitting anything for the request. */
  gateFile?: string;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
  /**
   * For `drive.download`: write these bytes to the request's `path` (the
   * engine's transfer temp) before replying. Lets a scenario prove verified
   * downloads and no-re-download resume behavior without a real SDK.
   */
  downloadContent?: string;
  /** Per-node download bytes, keyed by the request's `nodeUid`. */
  downloadContents?: Record<string, string>;
  /** Notifications emitted before the response. */
  before?: FakeNotification[];
  /** Notifications emitted after the response. */
  after?: FakeNotification[];
};

export type FakeSidecarScript = {
  auth?: {
    loggedIn?: boolean;
    email?: string;
    loginEmail?: string;
    gateFile?: string;
  };
  root?: FakeNode;
  children?: Record<string, FakeNode[]>;
  /**
   * Per-method rules, consumed in order (the last rule repeats). A rule
   * replaces the default handler for that method.
   */
  methods?: Record<string, FakeRule[]>;
  /** Notifications emitted after the drive.events.start response. */
  eventsStart?: { notifications?: FakeNotification[] };
  /** Extra node fixtures consulted by drive.getNode. */
  nodes?: FakeNode[];
};

export const DEFAULT_ROOT: FakeNode = {
  uid: "root",
  parentUid: null,
  name: "",
  type: "folder",
  size: null,
  mtime: 1_700_000_000,
  sha1: null,
  treeEventScopeId: "scope-main",
};

export function defaultScript(): FakeSidecarScript {
  return {
    auth: { loggedIn: true, email: "fixture@example.invalid" },
    root: { ...DEFAULT_ROOT },
    children: { root: [] },
    methods: {},
  };
}

export function resolveScript(script: FakeSidecarScript | undefined): FakeSidecarScript {
  const base = defaultScript();
  if (!script) return base;
  return {
    ...base,
    ...script,
    auth: { ...base.auth, ...script.auth },
    root: script.root ?? base.root,
    children: script.children ?? base.children,
    methods: script.methods ?? base.methods,
    eventsStart: script.eventsStart ?? base.eventsStart,
    nodes: script.nodes ?? base.nodes,
  };
}

/** Absolute path to the fake-sidecar entry, runnable by Bun. */
export function fakeSidecarEntry(): string {
  return fileURLToPath(new URL("./fake-sidecar.ts", import.meta.url));
}

/** The TypeScript runtime that should launch the fake sidecar. */
export function typescriptRuntime(): string {
  if (process.env.PDS_TESTKIT_RUNTIME) return process.env.PDS_TESTKIT_RUNTIME;
  const bunVersion = (process.versions as Record<string, string | undefined>).bun;
  return bunVersion ? process.execPath : "bun";
}
