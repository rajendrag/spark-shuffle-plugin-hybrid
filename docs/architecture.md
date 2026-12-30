# Architecture proposal

Phase 1 contains a build and native compatibility tests only. The following
design is pending review. No Spark API change has been made.

## Responsibility boundary

Spark retains SortShuffleManager, writer selection, stage recovery, task metrics,
serialization, aggregation and ordering. The plugin will own storage paths,
Hadoop FileSystem I/O, attempt-scoped publication and cleanup. Executors will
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

## Proposed Spark read abstraction

Start with ordinary blocking shuffles. Trace each selected block from
MapOutputTracker through the native reader. Resolve its storage before Spark
classifies it as executor-local, host-local or network-remote. A cloud block
can be produced by the very executor that now needs to fetch it.

Investigate an optional retrieval interface on ShuffleExecutorComponents with
a default native path. Spark should retain request budgets, cancellation,
metrics, failure attribution and downstream record processing. A backend should
receive block identity and return bounded bytes with explicit ownership and
close semantics. Decide whether a stream or an asynchronous buffer contract
preserves those guarantees before proposing an API. A whole-iterator override
would also move scheduling into the plugin, so evaluate it against that cost.

For cloud-only reads, resolve paths from registered attempt IDs. Read adjacent
index offsets, validate bounds and limit the data stream to that range. Estimated
MapStatus sizes cannot define byte boundaries. Preserve stream wrapping exactly
once. Report missing or corrupt output with its producer, map ID, logical map
index, shuffle and reduce IDs. Distinguish cancellation and credentials errors
from data loss.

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
