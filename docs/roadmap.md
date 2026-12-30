# Roadmap

1. **Foundation.** Build separately against Spark Core. Establish a commit
   contract test and native local shuffle baseline.
2. **Design review.** Agree on a generic retrieval boundary and the path from
   commit metadata to MapStatus. Review compatibility and failure semantics.
   Obtain approval before editing Spark. Keep the native manager.
3. **Cloud-only milestone.** Implement sequential Hadoop FileSystem writes and
   bounded reads. Cover native writer variants, cleanup, checksums, cancellation,
   compressed and encrypted streams. Verify the default Spark path is unchanged.
4. **Correctness.** Compare native and plugin results for repartition, aggregation,
   sort-merge joins, empty and large blocks, multiple stages and AQE ranges.
   Inject failed uploads, fetch failures, retries, speculation and executor loss.
5. **Object storage.** Test S3A against an S3-compatible service and then S3.
   Check multipart completion, orphan cleanup, request counts and memory bounds
   across executors before claiming dynamic allocation or Kubernetes support.
6. **Hybrid research.** Validate compact placement metadata and recovery before
   adding disk thresholds, mixed outputs, parallel ranges or bounded prefetch.

No performance or object-store correctness claims follow from the baseline.
