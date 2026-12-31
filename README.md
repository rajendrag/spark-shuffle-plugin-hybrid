# Cloud Shuffle Plugin for Apache Spark

This project aims to let Spark executors write and read shuffle output directly
through Hadoop FileSystem, initially S3A, without dedicated shuffle servers.
The design retains Spark's native shuffle manager.

The hybrid prototype requires the matching Spark Core and network shuffle
changes on local branch `codex/shuffle-block-fetcher`. Stock Spark does not yet
expose this API. Put the plugin JAR on both driver and executor classpaths.

## Local configuration

```properties
spark.shuffle.sort.io.plugin.class=org.apache.spark.shuffle.cloud.CloudShuffleDataIO
spark.shuffle.cloud.storage.uri=file:///tmp/cloud-shuffle/
spark.shuffle.cloud.maxLocalFetchDiskUsage=2g
```

By default all partitions use shared storage. Set
`spark.shuffle.cloud.firstExternalPartition=2` to keep partitions 0 and 1 on
local disk and write partitions 2 onward to shared storage. Zero selects all
shared, and a value at least as large as the partition count selects all local.
This is a fixed boundary for testing hybrid placement. It does not monitor disk usage.
The fetch disk limit applies separately to temporary downloads.

Use file storage only for local tests. Every executor and the driver must see the
same namespace. Each run owns a generated child directory. Cleanup targets only
that child. Legacy fetch and push shuffle are unsupported. The plugin does not
advertise reliable storage. Executor-loss recovery and S3A remain unverified.

The optional disk limit defaults to 2 GiB per executor. Spark still schedules
requests per task. The plugin charges exact staged payload lengths, including
partially written, queued and active files, until deletion. This excludes native
sort spills, the shuffle store itself, filesystem overhead and connector buffers.
The memory threshold is `spark.network.maxRemoteBlockSizeFetchToMem`. A block
requiring disk that exceeds the cap fails immediately. A busy budget defers
the download without blocking an I/O worker, with a two-minute wait limit.
A zero cap rejects all disk staging. Allow room for your largest disk-backed block.

## Build and test

Use JDK 21 for this Spark checkout and SBT 1.13.0. The build targets Java 17 and Scala 2.13.18.
Spark Core is provided by the deployment. Choose one dependency source.

### Local Spark checkout

For the default Spark 5.0.0-SNAPSHOT, export the compiled Spark Core classpath
from a matching Spark checkout. From this repository on macOS or Linux, with
SBT on PATH and Spark in the sibling directory, run

```sh
(cd ../spark && sbt 'export core/Compile/fullClasspath') | grep '^/.*core/target' | tail -1 > spark.classpath
export SPARK_CLASSPATH_FILE="$PWD/spark.classpath"
sbt test integration/test package
```

The file holds one platform-separated line of absolute entries. Regenerate it
after changing the Spark build or moving artifacts. Keep the referenced files
available. An SBT launcher JAR invoked with java -jar also works in place of sbt.

### Maven artifacts

Unset SPARK_CLASSPATH_FILE to resolve spark-core_2.13 from local Maven or
configured repositories. Matching patched Spark artifacts must already be available there. To try
another available version, set SPARK_VERSION and run

```sh
unset SPARK_CLASSPATH_FILE
sbt -Dspark.version="$SPARK_VERSION" test integration/test package
```

Version overrides do not imply API compatibility. The build does not publish
artifacts. No cloud credentials or external shuffle service are needed.

## Tests

- `sbt test` checks commit metadata, disk admission, release and cancellation.
- `sbt integration/test` compares native and external local aggregation and repartition workloads.

## Design and evidence

- [Architecture](docs/architecture.md)
- [Roadmap](docs/roadmap.md)
- [Research journal](docs/research-journal.md)

Licensed under the [Apache License 2.0](LICENSE).
