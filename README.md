# Cloud Shuffle Plugin for Apache Spark

This project aims to let Spark executors write and read shuffle output directly
through Hadoop FileSystem, initially S3A, without dedicated shuffle servers.
The design retains Spark's native shuffle manager.

**Phase 1** provides build configuration and native Spark baseline tests.
There is no runnable storage plugin yet. Packaging produces an empty scaffold.

## Build and test

Use JDK 17 or 21 and SBT 1.13.0. The build targets Java 17 and Scala 2.13.18.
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
configured repositories. The snapshot must already be available there. To try
another available version, set SPARK_VERSION and run

```sh
unset SPARK_CLASSPATH_FILE
sbt -Dspark.version="$SPARK_VERSION" test integration/test package
```

Version overrides do not imply API compatibility. The build does not publish
artifacts. No cloud credentials or external shuffle service are needed.

## Tests

- `sbt test` checks Spark commit metadata for skipped and large partitions.
- `sbt integration/test` runs a native local reduceByKey baseline in a forked JVM.

## Design and evidence

- [Architecture](docs/architecture.md)
- [Roadmap](docs/roadmap.md)
- [Research journal](docs/research-journal.md)

Licensed under the [Apache License 2.0](LICENSE).
