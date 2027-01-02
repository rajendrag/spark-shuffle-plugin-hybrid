# Hybrid shuffle placement

The plugin targets the experimental Spark fetch API in the companion checkout.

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
Spark routes plugin-selected blocks through the remote queue even when the producer
is local. Spark owns request scheduling, callbacks, result accounting and
cancellation. Spark batches consecutive partitions after routing when the reader
can concatenate streams. A batch never spans a routing gap. The plugin uses
four I/O workers and sequential block reads per request. A success callback
hands off fully materialized bytes. Spark retains a reference for its consumer.

The plugin reads the start and exclusive end offsets and charges the exact range length
against the request memory allowance or reserves it from the executor disk
budget before writing. A deferred request retries admission after 25 ms.
The last buffer release closes the file stream, deletes the file and unregisters
it. A failed delete keeps the reservation until a successful cleanup retry.
A persistent delete failure can strand capacity until executor shutdown.

Checksums are recorded in the index after the offsets. Storage-specific
checksum diagnosis is not implemented. External reads skip producer diagnosis.
Local file testing does not establish object-store correctness.

## Placement and metadata

The writer delegates partitions below the configured boundary to Spark's local
writer and the remainder to the shared writer. Each active writer maintains a
full-width index with empty slots for skipped partitions. After both commits,
the plugin combines their lengths and attaches five bytes to the commit message.
Version 1 stores a version byte followed by a big-endian signed 32-bit nonnegative
first external partition. The default cloud-only mode omits the payload.

Spark carries the opaque value with the winning map status. The tracker captures
one reference per requested map index alongside the block groups. The iterator
calls shouldFetchBlock before locality selection. The plugin checks the committed
boundary against the absolute reduce ID. Missing metadata in hybrid mode and
malformed payloads fail the read. Native blocks retain Spark's locality choices.

The producer identity remains unchanged. Mixed output is not advertised as
durable. Adaptive placement and executor-loss recovery remain open issues.
