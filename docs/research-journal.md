# Research journal

## 2026-12-29 — Spark source investigation and Phase 1

Source baseline is apache/spark commit 4058a6dc7326e299372c9a00b9dba47e89b7b054.

### Observed in source

- SortShuffleManager selects three native writers using ShuffleExecutorComponents.
  ShuffleMapOutputWriter permits skipped partitions in increasing order.
- MapOutputCommitMessage supports optional metadata. The native writers consume
  lengths without forwarding that metadata to MapStatus.
- BlockStoreShuffleReader constructs ShuffleBlockFetcherIterator directly.
  Its local, host-local and remote paths bypass ShuffleDataIO retrieval.
- ShuffleMapTask normally uses taskAttemptId. The old protocol uses partitionId.
  MapOutputTracker registers an attempt against a logical map index.
- DAGScheduler consults supportsReliableStorage on executor loss.

### Decision

Retain Spark's native manager. The earlier custom manager proposal is superseded.
Keep the standalone project independent and seek approval for any Spark changes.

### Open questions

- Can a backend provide bounded reads while Spark retains in-flight accounting
  and cancellation, including reads that fail after a stream has been opened?
- Can placement pass through compressed statuses without growing native payloads?
- Which local outputs must be invalidated after producer loss in a mixed map?
- How should storage checksums interact with Spark corruption diagnostics?

### Public references

[IBM Spark S3 Shuffle](https://github.com/IBM/spark-s3-shuffle) illustrates
Hadoop FileSystem storage. [Apache Celeborn](https://github.com/apache/celeborn)
illustrates a service-based design. Both were architectural references only.

### Baseline validation

Compiled Spark Core from a temporary archive of the source baseline using
SBT 1.13.0 and Temurin 21.0.8. With its exported compile classpath, the unit
contract test and local native reduceByKey test passed. Four input partitions
produced three keys across seven reducers. The package task succeeded.
The integration JVM needed module opens for Spark serialization. No plugin
I/O, Maven artifact resolution for Spark, or object storage was tested.
