import { expect, test } from "nsh/test";
import {
  formatActivityKind,
  formatBytes,
  formatCacheCap,
  formatClockTime,
  formatCount,
  formatDuration,
  formatMode,
  plural,
  pluralize,
} from "./format";

test("plurals and counts stay exact", () => {
  expect(plural(1)).toBe("");
  expect(plural(2)).toBe("s");
  expect(pluralize(1, "event", "events")).toBe("event");
  expect(pluralize(0, "event", "events")).toBe("events");
  expect(formatCount("9007199254740993")).toBe("9007199254740993");
  expect(formatCount(12)).toBe("12");
  expect(formatCount("012")).toBe("0");
  expect(formatCount(Number.NaN)).toBe("0");
});

test("bytes use binary units and one decimal", () => {
  expect(formatBytes("0")).toBe("0 B");
  expect(formatBytes("1023")).toBe("1023 B");
  expect(formatBytes("1024")).toBe("1.0 KB");
  expect(formatBytes("1536")).toBe("1.5 KB");
  expect(formatBytes(String(1024 ** 3))).toBe("1.0 GB");
  expect(formatBytes(String(10 * 1024 ** 3))).toBe("10.0 GB");
  expect(formatBytes("18446744073709551615")).toBe("16.0 EB");
  expect(formatBytes("not-bytes")).toBe("—");
  expect(formatCacheCap(null)).toBe("Unlimited");
});

test("durations and modes format consistently", () => {
  expect(formatDuration(0)).toBe("0s");
  expect(formatDuration(500)).toBe("500ms");
  expect(formatDuration(1000)).toBe("1s");
  expect(formatDuration(1500)).toBe("1.5s");
  expect(formatMode("mirror")).toBe("Mirror everything");
  expect(formatMode("placeholders")).toBe("On demand (placeholders)");
  expect(formatMode(null)).toBe("Waiting for engine");
});

test("clock time is local and zero padded", () => {
  const unix = 1_700_000_000;
  const date = new Date(unix * 1000);
  const expected = [date.getHours(), date.getMinutes(), date.getSeconds()]
    .map((value) => String(value).padStart(2, "0"))
    .join(":");
  expect(formatClockTime(unix)).toBe(expected);
});

test("activity kinds map to readable labels", () => {
  expect(formatActivityKind("Uploaded")).toBe("Uploaded");
  expect(formatActivityKind("GuardPaused")).toBe("Guard paused");
  expect(formatActivityKind("UploadErrored")).toBe("Upload error");
  expect(formatActivityKind("SidecarUnavailable")).toBe("Sidecar unavailable");
  expect(formatActivityKind("CustomKind")).toBe("CustomKind");
});
