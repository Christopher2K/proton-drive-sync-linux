import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import {
  copyFileSync,
  existsSync,
  lstatSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
} from "node:fs";
import { readFile } from "node:fs/promises";
import { join, relative, resolve, sep } from "node:path";
import { ObservationNormalizer } from "./normalize.ts";
import { testkitTmpBase } from "./workspace.ts";

export type SidecarEvent = Record<string, unknown> & { direction?: string };
export type SidecarObservation = {
  events: Record<string, unknown>[];
  requestMethods: string[];
};

export type LogicalDbDump = {
  tables: {
    name: string;
    columns: string[];
    rows: Record<string, unknown>[];
  }[];
};

export type FsEntry = {
  path: string;
  type: "file" | "dir" | "symlink" | "socket" | "other";
  mode: string;
  size?: number;
  sha256?: string;
  target?: string;
  mtimeSec?: number;
};

export type FsObservation = {
  entries: FsEntry[];
};

export type FsHashOptions = {
  normalizer?: ObservationNormalizer;
  /** Basenames or workspace-relative paths to omit at any depth. */
  exclude?: string[];
  /** Include seconds-resolution mtime; off by default to avoid clock noise. */
  includeMtime?: boolean;
};

export function readSidecarTranscript(path: string): SidecarEvent[] {
  if (!existsSync(path)) return [];
  const text = readFileSync(path, "utf8");
  const events: SidecarEvent[] = [];
  for (const [index, line] of text.split("\n").entries()) {
    if (line.trim() === "") continue;
    try {
      events.push(JSON.parse(line) as SidecarEvent);
    } catch (error) {
      throw new Error(`testkit: invalid sidecar transcript line ${index + 1} in ${path}: ${String(error)}`);
    }
  }
  return events;
}

export function normalizeSidecar(
  raw: SidecarEvent[],
  normalizer: ObservationNormalizer,
): SidecarObservation {
  const events = raw.map((event) => normalizer.normalizeSidecarEvent(event));
  const requestMethods = raw
    .filter((event) => event.direction === "request")
    .map((event) => String(event.method ?? "<missing-method>"));
  return { events, requestMethods };
}

/**
 * Read a logical dump: user tables in schema-name order, rows in physical
 * order (rowid included when available), values normalized by column.
 */
export async function dumpLogicalDb(
  dbPath: string,
  normalizer: ObservationNormalizer,
): Promise<LogicalDbDump | null> {
  if (!existsSync(dbPath)) return null;

  let scratch: string | null = null;
  let openPath = dbPath;
  try {
    let db: Database;
    try {
      db = new Database(dbPath, { readonly: true });
      // Force a read so a missing/stale WAL fails here rather than mid-dump.
      db.query("SELECT name FROM sqlite_master LIMIT 1").all();
    } catch {
      // A process that exited without checkpointing can leave a WAL that a
      // read-only open cannot attach. Dump a copy instead of mutating the
      // captured root.
      scratch = mkdtempSync(join(testkitTmpBase(), "pds-testkit-dbdump-"));
      openPath = join(scratch, "state.db");
      for (const suffix of ["", "-wal", "-shm"]) {
        if (existsSync(dbPath + suffix)) copyFileSync(dbPath + suffix, openPath + suffix);
      }
      db = new Database(openPath, { readonly: true });
    }
    try {
      return readTables(db, normalizer);
    } finally {
      db.close();
    }
  } finally {
    if (scratch) rmSync(scratch, { recursive: true, force: true, maxRetries: 3 });
  }
}

function readTables(db: Database, normalizer: ObservationNormalizer): LogicalDbDump {
  const tableRows = db
    .query(
      "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .all() as { name: string; sql: string | null }[];

  const tables: LogicalDbDump["tables"] = [];
  for (const table of tableRows) {
    const safeName = table.name.replace(/"/g, '""');
    const withoutRowid = /\bWITHOUT\s+ROWID\b/i.test(table.sql ?? "");
    const select = withoutRowid ? `SELECT * FROM "${safeName}"` : `SELECT rowid AS __rowid, * FROM "${safeName}"`;
    const rawRows = db.query(select).all() as Record<string, unknown>[];
    const columns = rawRows.length > 0 ? Object.keys(rawRows[0]) : tableColumns(db, table.name, withoutRowid);
    const rows = rawRows.map((row) => {
      const normalized: Record<string, unknown> = {};
      for (const column of columns) {
        normalized[column] =
          column === "__rowid" ? row[column] : normalizer.normalizeDbValue(column, row[column]);
      }
      return normalized;
    });
    tables.push({ name: table.name, columns, rows });
  }
  return { tables };
}

function tableColumns(db: Database, table: string, withoutRowid: boolean): string[] {
  const safeName = table.replace(/"/g, '""');
  const info = db.query(`PRAGMA table_info("${safeName}")`).all() as { name: string }[];
  const columns = info.map((column) => column.name);
  return withoutRowid ? columns : ["__rowid", ...columns];
}

/** Recursively hash a filesystem tree into a sorted, relative-path observation. */
export async function hashFilesystemTree(
  root: string,
  options: FsHashOptions = {},
): Promise<FsObservation> {
  const absoluteRoot = resolve(root);
  const exclude = new Set(options.exclude ?? []);
  const entries: FsEntry[] = [];

  const walk = async (current: string): Promise<void> => {
    let names: string[];
    try {
      names = readdirSync(current).sort();
    } catch {
      return;
    }
    for (const name of names) {
      const absolute = join(current, name);
      const rel = relative(absoluteRoot, absolute).split(sep).join("/");
      if (exclude.has(name) || exclude.has(rel)) continue;
      let st: ReturnType<typeof lstatSync>;
      try {
        st = lstatSync(absolute);
      } catch {
        continue;
      }
      const mode = (st.mode & 0o777).toString(8).padStart(4, "0");
      const common: FsEntry = {
        path: options.normalizer ? options.normalizer.normalizePath(rel) : rel,
        type: "other",
        mode,
      };
      if (options.includeMtime) common.mtimeSec = Math.floor(st.mtimeMs / 1000);

      if (st.isDirectory()) {
        entries.push({ ...common, type: "dir" });
        await walk(absolute);
      } else if (st.isFile()) {
        const bytes = readFileSync(absolute);
        entries.push({
          ...common,
          type: "file",
          size: bytes.length,
          sha256: createHash("sha256").update(bytes).digest("hex"),
        });
      } else if (st.isSymbolicLink()) {
        const target = readlinkSync(absolute);
        entries.push({
          ...common,
          type: "symlink",
          target: options.normalizer
            ? (options.normalizer.normalizeValue(target, ["target"]) as string)
            : target,
        });
      } else if (st.isSocket()) {
        entries.push({ ...common, type: "socket" });
      } else {
        entries.push({ ...common, type: "other" });
      }
    }
  };

  await walk(absoluteRoot);
  entries.sort((a, b) => a.path.localeCompare(b.path));
  return { entries };
}

export async function readTextFile(path: string): Promise<string> {
  return readFile(path, "utf8");
}
