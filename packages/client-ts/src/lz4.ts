/**
 * LZ4 for large values, a matter between clients: the server stores the bytes
 * it is given. A compressed value is {@link LZ4_MARK}, then the length of the
 * MessagePack as a little-endian `u32` and that MessagePack as one LZ4 block,
 * which is what `lz4-napi` reads and writes. That is a native addon, so only
 * the TCP transport may import this module.
 */
import { compressSync, uncompressSync } from "lz4-napi";
import type { Compression } from "./transport.js";
import { LZ4_MARK } from "./value.js";
import { DecodeError, loadU32, MAX_FRAME } from "./wire.js";

/** The mark and the `u32` length. */
const HEAD = 5;

/** `b` as the Buffer the addon takes, not copied. */
function buffer(b: Uint8Array): Buffer {
  return Buffer.from(b.buffer, b.byteOffset, b.byteLength);
}

function compress(value: Uint8Array): Uint8Array {
  // Readers refuse to decompress more than this.
  if (value.length > MAX_FRAME) return value;
  const packed = compressSync(buffer(value));
  if (1 + packed.length >= value.length) return value;
  const out = new Uint8Array(1 + packed.length);
  out[0] = LZ4_MARK;
  out.set(packed, 1);
  return out;
}

function decompress(stored: Uint8Array): Uint8Array {
  if (stored.length < HEAD) {
    throw new DecodeError("truncated LZ4-compressed value");
  }
  // The length is only a claim, and allocated before it is proven.
  const len = loadU32(stored, 1);
  if (len > MAX_FRAME) {
    throw new DecodeError(
      `compressed value of ${len} bytes exceeds the limit of ${MAX_FRAME}`,
    );
  }
  const b = uncompressSync(buffer(stored.subarray(1)));
  // Not the Buffer itself: binary in the value is decoded as views of it.
  return new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
}

/** Compress values longer than `threshold` bytes; decompress any. */
export function lz4(threshold: number): Compression {
  return { threshold, compress, decompress };
}
