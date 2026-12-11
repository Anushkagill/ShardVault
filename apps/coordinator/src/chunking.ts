// A network stream can split a file at arbitrary places. The chunker makes the same storage
// boundaries even when packets arrive differently.
import { HttpError } from "@shardvault/contracts";

// A stream may send arbitrary pieces. Chhote pieces ko jodkar fixed-size chunk banao.
export async function* chunksFrom(
  input: AsyncIterable<Uint8Array>, size: number, declared: number, signal: AbortSignal,
): AsyncGenerator<Buffer> {
  // count tracks the whole request, used tracks the filled bytes in this buffer, and offset tracks
  // the current network piece.
  let count = 0;
  let used = 0;
  // Make one buffer at most the requested chunk size. A small file, including zero bytes, uses a
  // smaller buffer.
  const buffer = Buffer.alloc(Math.min(size, declared));
  for await (const part of input) {
    signal.throwIfAborted();
    count += part.byteLength;
    if (count > declared) throw new HttpError(413, "BODY_TOO_LARGE", "File exceeded its declared size.");
    let offset = 0;
    while (offset < part.byteLength) {
      // Copy only what fits. Extra bytes from the same network piece are carried into the next storage
      // chunk.
      const take = Math.min(buffer.length - used, part.byteLength - offset);
      buffer.set(part.subarray(offset, offset + take), used);
      used += take;
      offset += take;
      if (used === buffer.length) {
        // The consumer finishes each write before asking us to reuse this buffer.
        yield buffer;
        used = 0;
      }
    }
  }
  signal.throwIfAborted();
  if (count !== declared) throw new HttpError(400, "BODY_LENGTH_MISMATCH", "The upload ended before its declared length.");
  // At the end, yield only the filled tail. Exact multiples and empty uploads do not produce an
  // extra empty chunk.
  if (used) yield buffer.subarray(0, used);
}
