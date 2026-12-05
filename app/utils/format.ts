import type { SyncMode } from "@app/features/engine/protocol";

const DECIMAL = /^(?:0|[1-9]\d*)$/;

/** Reads a non-negative decimal string without losing precision. */
export const decimalToBigInt = (value: string): bigint | null =>
  DECIMAL.test(value) ? BigInt(value) : null;

/** Returns the plural suffix for `count`. */
export const plural = (count: number): "" | "s" => (count === 1 ? "" : "s");

/** Chooses the singular or plural word for `count`. */
export const pluralize = (count: number, one: string, many: string): string =>
  count === 1 ? one : many;

/** Formats a decimal count without inventing precision or separators. */
export const formatCount = (value: string | number): string => {
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return "0";
    return String(Math.max(0, Math.trunc(value)));
  }
  const parsed = decimalToBigInt(value);
  return parsed === null ? "0" : parsed.toString();
};

const BYTE_UNITS = ["KB", "MB", "GB", "TB", "PB", "EB"] as const;

/** Formats bytes with binary units and one decimal above 1 KiB. */
export const formatBytes = (value: string | number | bigint): string => {
  const bytes =
    typeof value === "bigint"
      ? value
      : typeof value === "number"
        ? Number.isFinite(value)
          ? BigInt(Math.max(0, Math.trunc(value)))
          : 0n
        : decimalToBigInt(value);
  if (bytes === null) return "—";
  if (bytes < 1024n) return `${bytes} B`;

  let divisor = 1024n;
  let unit = 0;
  while (unit < BYTE_UNITS.length - 1 && bytes / divisor >= 1024n) {
    divisor *= 1024n;
    unit += 1;
  }

  let whole = bytes / divisor;
  const remainder = bytes % divisor;
  let tenths = Number((remainder * 10n + divisor / 2n) / divisor);
  if (tenths >= 10) {
    whole += 1n;
    tenths = 0;
  }
  return `${whole}.${tenths} ${BYTE_UNITS[unit]}`;
};

/** Formats a cache cap; null means unlimited. */
export const formatCacheCap = (value: string | null): string =>
  value === null ? "Unlimited" : formatBytes(value);

/** Formats a millisecond delay as a short duration. */
export const formatDuration = (milliseconds: number): string => {
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) return "0s";
  if (milliseconds < 1000) return `${Math.round(milliseconds)}ms`;
  const seconds = milliseconds / 1000;
  return Number.isInteger(seconds) ? `${seconds}s` : `${seconds.toFixed(1)}s`;
};

/** Formats a Unix timestamp in seconds as local wall-clock time. */
export const formatClockTime = (unixSeconds: number): string => {
  const date = new Date(unixSeconds * 1000);
  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");
  const seconds = String(date.getSeconds()).padStart(2, "0");
  return `${hours}:${minutes}:${seconds}`;
};

/** Formats the effective sync mode. */
export const formatMode = (mode: SyncMode | null): string => {
  if (mode === null) return "Waiting for engine";
  return mode === "mirror" ? "Mirror everything" : "On demand (placeholders)";
};

/** Formats an activity kind for the feed. */
export const formatActivityKind = (kind: string): string => {
  switch (kind) {
    case "Uploaded":
      return "Uploaded";
    case "Downloaded":
      return "Downloaded";
    case "Trashed":
      return "Trashed";
    case "Conflict":
      return "Conflict";
    case "GuardPaused":
      return "Guard paused";
    case "UploadErrored":
      return "Upload error";
    case "DownloadErrored":
      return "Download error";
    case "ConnectionError":
      return "Connection error";
    case "SignInRequired":
      return "Sign-in required";
    case "SidecarUnavailable":
      return "Sidecar unavailable";
    case "Skipped":
      return "Skipped";
    default:
      return kind;
  }
};
