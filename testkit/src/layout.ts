import { realpathSync } from "node:fs";
import { join, resolve } from "node:path";

/**
 * Per-root state-layout helpers shared by scenarios that need to observe the
 * engine's *actual* state database rather than assume a fixed location.
 *
 * `rootKey` is the exact Rust `std::hash::DefaultHasher` (SipHash-1-3, zero
 * keys) over `std::path::Path::hash`, formatted as 16 lowercase hex digits.
 * The shared fixture (`testkit/fixtures/root-key/vectors.json`) pins it.
 *
 * Keeping this in the harness lets mirror scenarios (in-root `.pds/state.db`)
 * and placeholder/external scenarios (`roots/<key>/state.db`) be observed with
 * one lookup without weakening the comparison. Physical layout parity is a
 * separate assertion: callers that care about the selected directory pass an
 * explicit `dbPath` instead of the candidate list.
 */

const MASK = (1n << 64n) - 1n;

function rotateLeft(value: bigint, bits: bigint): bigint {
  return ((value << bits) | (value >> (64n - bits))) & MASK;
}

function rotateRight(value: bigint, bits: bigint): bigint {
  return ((value >> bits) | (value << (64n - bits))) & MASK;
}

function le64(bytes: Uint8Array): bigint {
  let value = 0n;
  for (let index = 0; index < 8; index += 1) {
    value |= BigInt(bytes[index] ?? 0) << BigInt(8 * index);
  }
  return value;
}

class SipHash13 {
  private v0 = 0x736f6d6570736575n;
  private v1 = 0x646f72616e646f6dn;
  private v2 = 0x6c7967656e657261n;
  private v3 = 0x7465646279746573n;
  private readonly buffer: number[] = [];
  private length = 0n;

  private round(): void {
    this.v0 = (this.v0 + this.v1) & MASK;
    this.v1 = rotateLeft(this.v1, 13n);
    this.v1 ^= this.v0;
    this.v0 = rotateLeft(this.v0, 32n);
    this.v2 = (this.v2 + this.v3) & MASK;
    this.v3 = rotateLeft(this.v3, 16n);
    this.v3 ^= this.v2;
    this.v0 = (this.v0 + this.v3) & MASK;
    this.v3 = rotateLeft(this.v3, 21n);
    this.v3 ^= this.v0;
    this.v2 = (this.v2 + this.v1) & MASK;
    this.v1 = rotateLeft(this.v1, 17n);
    this.v1 ^= this.v2;
    this.v2 = rotateLeft(this.v2, 32n);
  }

  private absorb(block: bigint): void {
    this.v3 ^= block;
    this.round();
    this.v0 ^= block;
  }

  write(bytes: Uint8Array): void {
    this.length += BigInt(bytes.length);
    for (const byte of bytes) {
      this.buffer.push(byte);
      if (this.buffer.length === 8) {
        this.absorb(le64(Uint8Array.from(this.buffer)));
        this.buffer.length = 0;
      }
    }
  }

  finish(): bigint {
    let tail = 0n;
    for (let index = 0; index < this.buffer.length; index += 1) {
      tail |= BigInt(this.buffer[index] ?? 0) << BigInt(8 * index);
    }
    const finalBlock = ((this.length & 0xffn) << 56n) | tail;
    this.absorb(finalBlock);
    this.v2 ^= 0xffn;
    this.round();
    this.round();
    this.round();
    return this.v0 ^ this.v1 ^ this.v2 ^ this.v3;
  }
}

/** Rust `Path::hash` on Unix (component walk + chunk-length checksum). */
function hashPath(path: string): bigint {
  const hasher = new SipHash13();
  const bytes = Buffer.from(path, "utf8");
  let componentStart = 0;
  let chunkBits = 0n;

  const hashComponent = (start: number, end: number): void => {
    if (end <= start) return;
    const component = bytes.subarray(start, end);
    chunkBits += BigInt(component.length);
    chunkBits = rotateRight(chunkBits, 2n);
    hasher.write(component);
  };

  for (let index = 0; index < bytes.length; index += 1) {
    if (bytes[index] !== 0x2f) continue;
    hashComponent(componentStart, index);
    componentStart = index + 1;
    const tail = bytes.subarray(componentStart);
    if (tail.length === 1 && tail[0] === 0x2e) {
      componentStart += 1;
    } else if (tail.length >= 2 && tail[0] === 0x2e && tail[1] === 0x2f) {
      componentStart += 1;
    }
  }
  hashComponent(componentStart, bytes.length);

  const checksum = Buffer.alloc(8);
  checksum.writeBigUInt64LE(chunkBits);
  hasher.write(checksum);
  return hasher.finish();
}

/** The 16-hex-digit per-root state key for a path (no canonicalization). */
export function rootKey(path: string): string {
  return hashPath(path).toString(16).padStart(16, "0");
}

/** Canonicalize an existing root the way both engines do before keying state. */
export function canonicalRoot(root: string): string {
  try {
    return realpathSync.native(root);
  } catch {
    return resolve(root);
  }
}

/** `$XDG_DATA_HOME/proton-drive-sync/roots/<key>` for a canonical root. */
export function engineStateDir(root: string, xdgData: string): string {
  return join(xdgData, "proton-drive-sync", "roots", rootKey(canonicalRoot(root)));
}

/** External per-root state DB (placeholder layout and adopted-legacy layout). */
export function externalStateDb(root: string, xdgData: string): string {
  return join(engineStateDir(root, xdgData), "state.db");
}

/** Classic in-root state DB (plain mirror layout). */
export function inRootStateDb(root: string): string {
  return join(root, ".pds", "state.db");
}

/**
 * Candidate state DB paths, in preference order: the classic in-root DB first,
 * then the external per-root DB. Callers that need to assert layout parity must
 * not use this helper; it exists so behavioral scenarios can read whichever DB
 * the engine actually uses.
 */
export function stateDbCandidates(root: string, xdgData: string): string[] {
  return [inRootStateDb(root), externalStateDb(root, xdgData)];
}
