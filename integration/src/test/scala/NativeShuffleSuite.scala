package cloudshuffle

import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.funsuite.AnyFunSuite

class NativeShuffleSuite extends AnyFunSuite {
  test("native Spark shuffle baseline with multiple maps and empty reducers") {
    baseline(None)
  }

  for {
    threshold <- Seq("1m", "1b")
    boundary <- Seq(None, Some(0), Some(2), Some(100))
  } {
    test(s"shuffle with $threshold memory threshold and boundary $boundary") {
      val dir = java.nio.file.Files.createTempDirectory("cloud-shuffle-test")
      try {
        baseline(Some(dir.toUri.toString -> threshold), boundary)
        scala.util.Using.resource(java.nio.file.Files.list(dir)) { files =>
          assert(files.count() == 0)
        }
      } finally {
        java.nio.file.Files.deleteIfExists(dir)
      }
    }
  }

  private def baseline(
      external: Option[(String, String)],
      boundary: Option[Int] = None): Unit = {
    val conf = new SparkConf(false)
      .setMaster("local[2]")
      .setAppName("cloud-shuffle-baseline")
      .set("spark.ui.enabled", "false")
      .set("spark.shuffle.sort.bypassMergeThreshold", "8")
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
    external.foreach { case (uri, threshold) =>
      conf.set("spark.shuffle.sort.io.plugin.class",
        "org.apache.spark.shuffle.cloud.CloudShuffleDataIO")
        .set("spark.shuffle.cloud.storage.uri", uri)
        .set("spark.shuffle.cloud.maxLocalFetchDiskUsage", "1k")
        .set("spark.network.maxRemoteBlockSizeFetchToMem", threshold)
    }
    boundary.foreach(n => conf.set("spark.shuffle.cloud.firstExternalPartition", n.toString))
    val sc = new SparkContext(conf)
    try {
      val totals = sc.parallelize(1 to 12, 4).map(i => (i % 3, i)).reduceByKey(_ + _, 7)
      assert(totals.getNumPartitions == 7)
      assert(totals.collect().sorted.toList == List((0, 30), (1, 22), (2, 26)))
      val values = sc.parallelize(1 to 100, 4)
      val repartitioned = values.repartition(5).repartition(12)
      assert(repartitioned.collect().sorted.toSeq == (1 to 100))
      external.foreach { case (uri, _) =>
        val root = java.nio.file.Paths.get(java.net.URI.create(uri))
        if (!boundary.contains(100)) {
          scala.util.Using.resource(java.nio.file.Files.walk(root)) { paths =>
            assert(paths.anyMatch(_.toString.endsWith(".index")))
          }
        } else {
          scala.util.Using.resource(java.nio.file.Files.list(root)) { paths =>
            assert(!paths.findAny().isPresent)
          }
        }
      }
    } finally {
      sc.stop()
    }
  }
}
