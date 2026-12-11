// This gate shares the four slots between uploads and downloads. Memory aur temporary disk usage
// control mein rehta hai.
import type { IncomingMessage, ServerResponse } from "node:http";
import { errorResponse, HttpError, MAX_TRANSFERS, TRANSFER_TIMEOUT_MS } from "@shardvault/contracts";

export class TransferLimits {
  private active = 0;
  private readonly shuttingDown = new AbortController();

  // Signal existing work and refuse new transfers during shutdown, so active streams can close and
  // clean up.
  shutdown(): void {
    this.shuttingDown.abort();
  }

  // The callback does one transfer and returns its result. A fifth request receives a 503
  // immediately, without waiting in an in-memory queue.
  async run<T>(request: IncomingMessage, response: ServerResponse, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
    // One shared count for upload and download. Fifth request waits outside, not in memory.
    if (this.active >= MAX_TRANSFERS || this.shuttingDown.signal.aborted) {
      throw new HttpError(503, "TRANSFER_LIMIT_REACHED", "The Coordinator has no free transfer slot.");
    }
    this.active++;
    const disconnected = new AbortController();
    const deadline = AbortSignal.timeout(TRANSFER_TIMEOUT_MS);
    // One signal stops the work when the client leaves, the overall deadline expires, or the service
    // begins shutting down.
    const signal = AbortSignal.any([disconnected.signal, deadline, this.shuttingDown.signal]);
    const onClose = () => { if (!response.writableFinished) disconnected.abort(); };
    const onCancel = () => {
      if (!request.complete) request.destroy();
      else if (deadline.aborted) {
        // The client deadline ends now. Database outcome checks and closing handles can still finish.
        errorResponse(response, new HttpError(503, "TRANSFER_DEADLINE_EXCEEDED", "The transfer took too long."),
          String(response.getHeader("X-Request-Id")));
      }
    };
    response.once("close", onClose);
    signal.addEventListener("abort", onCancel, { once: true });
    try {
      return await work(signal);
    } catch (error) {
      if (deadline.aborted) throw new HttpError(503, "TRANSFER_DEADLINE_EXCEEDED", "The transfer took too long.");
      throw error;
    } finally {
      // Finally releases listeners and the occupied slot after the work has settled, even if it
      // rejected.
      signal.removeEventListener("abort", onCancel);
      response.removeListener("close", onClose);
      this.active--;
    }
  }
}
