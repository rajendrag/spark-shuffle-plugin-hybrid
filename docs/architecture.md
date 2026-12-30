# Cloud-only prototype and proposed hybrid placement

The plugin targets the experimental Spark fetch API in the companion checkout.
Hybrid placement remains a design proposal.

## Responsibility boundary

Spark retains SortShuffleManager, writer selection, stage recovery, task metrics,
serialization, aggregation and ordering. The plugin owns storage paths,
Hadoop FileSystem I/O, attempt-scoped publication and cleanup. Executors
access shared storage directly. No shuffle service or custom manager is planned.

## Write and commit

Implement ShuffleDataIO and its driver, executor, map output and partition
components. Stream partitions in increasing order into one immutable data object
per application run, shuffle and map attempt. Fill gaps for skipped partitions.
Close data before publishing a separate index of 64-bit cumulative offsets.
Preserve partition checksums when enabled. Return exact lengths only after both
objects are readable. Never use listing or rename to select a winning attempt.

Spark registration chooses the readable map ID. Keep the logical map index for
failure reporting. Reject legacy map IDs that collide across attempts. Make abort
and task cleanup idempotent, including failures before commit. Clean abandoned
objects within the run namespace. Driver loss needs a separate expiry policy.
Intermediate native spills may still use executor disk.

## External retrieval

ShuffleExecutorComponents optionally creates a shared ShuffleBlockFetcher.
Spark routes ordinary blocks through the remote queue even when the producer
is local. Spark owns request scheduling, callbacks, result accounting and
cancellation. Batch reads are disabled for external blocks. The plugin uses
four I/O workers and sequential block reads per request. A success callback
hands off fully materialized bytes. Spark retains a reference for its consumer.

The plugin reads two adjacent offsets and charges the exact range length
against the request memory allowance or reserves it from the executor disk
budget before writing. A deferred request retries admission after 25 ms.
The last buffer release closes the file stream, deletes the file and unregisters
it. A failed delete keeps the reservation until a successful cleanup retry.
A persistent delete failure can strand capacity until executor shutdown.

Checksums are recorded in the index after the offsets. Storage-specific
checksum diagnosis is not implemented. External reads skip producer diagnosis.
Local file testing does not establish object-store correctness.

## Proposed per-block placement

A single BlockManagerId describes the producer, not each partition's storage.
Keep producer identity for scheduler bookkeeping. Model placement separately
in MapStatus and preserve it through tracker serialization and block selection.
Evaluate uniform local and uniform shared defaults plus a compact bitmap for
mixed outputs. A bitmap costs ceil(partition count / 8) bytes before framing
and represents two storage classes only. Do not encode URIs in every status.

The writer-to-status bridge is missing today. Investigate how optional commit
metadata could reach both compressed status variants and the reader. Preserve
the native wire format or specify version negotiation. Split batches at backend
boundaries. Test empty blocks, speculation, tracker caching and executor loss.
A global reliable-storage flag cannot describe partially local output. Until
recovery semantics are designed, do not advertise mixed output as durable.

Uniform cloud placement needs no per-block bitmap. Keep hybrid metadata and
adaptive placement separate from the first cloud-only implementation.
