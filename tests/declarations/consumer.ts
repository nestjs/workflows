import type { WorkflowWorker } from '@nestjs/workflows';

// Compile-time checks against the built declarations in `dist`, as a consumer
// sees them. Verified by `tsc -p tests/declarations` after `npm run build`.

// What the package marks as internal is not in its declarations.
export function internals(worker: WorkflowWorker) {
  // @ts-expect-error internal: the client tells the worker to look for work
  worker.kick;
  // @ts-expect-error internal
  worker.noticeCancel;
  // @ts-expect-error internal: the module shuts the worker down
  worker.shutdown;
  void worker.drain();
}
