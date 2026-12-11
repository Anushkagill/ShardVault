// Tiny four-byte chunks make boundary behavior easy to see. Production can use bigger chunks with
// the same algorithm.
import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { chunksFrom } from "../src/chunking.js";

// Collect copies of yielded buffers for comparison. The production consumer reads each yielded
// piece before the chunker reuses it.
async function read(parts: Buffer[], length: number): Promise<Buffer[]> {
  // Copy here because the real Coordinator finishes one write before buffer reuse.
  async function* incoming() { yield* parts; }
  const chunks: Buffer[] = [];
  for await (const chunk of chunksFrom(incoming(), 4, length, new AbortController().signal)) chunks.push(Buffer.from(chunk));
  return chunks;
}

describe("bounded chunking", () => {
  // Run the same assertions for each file size and change how the input is split. A network packet
  // boundary should never affect a stored chunk.
  it.each([[0, []], [1, [1]], [3, [3]], [4, [4]], [5, [4, 1]], [11, [4, 4, 3]]] as const)(
    "keeps order and correct sizes for %i bytes", async (length, sizes) => {
      const bytes = Buffer.from("abcdefghijk".slice(0, length));
      const chunks = await read([bytes.subarray(0, 2), bytes.subarray(2)], length);
      expect(chunks.map((chunk) => chunk.length)).toEqual(sizes);
      expect(Buffer.concat(chunks)).toEqual(bytes);
      const again = await read([bytes], length);
      const hashes = (items: Buffer[]) => items.map((item) => createHash("sha256").update(item).digest("hex"));
      expect(hashes(chunks)).toEqual(hashes(again));
    },
  );

  // A sender's declared length can be wrong. Test both underflow and overflow rather than trusting
  // the header.
  it("rejects too few or too many bytes", async () => {
    await expect(read([Buffer.from("abc")], 4)).rejects.toMatchObject({ code: "BODY_LENGTH_MISMATCH" });
    await expect(read([Buffer.from("abc")], 2)).rejects.toMatchObject({ code: "BODY_TOO_LARGE" });
  });
});
