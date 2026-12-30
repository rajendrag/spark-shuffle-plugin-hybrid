package cloudshuffle

import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.funsuite.AnyFunSuite

class NativeShuffleSuite extends AnyFunSuite {
  test("native Spark shuffle baseline with multiple maps and empty reducers") {
    val conf = new SparkConf(false)
      .setMaster("local[2]")
      .setAppName("cloud-shuffle-baseline")
      .set("spark.ui.enabled", "false")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
    val sc = new SparkContext(conf)
    try {
      val totals = sc.parallelize(1 to 12, 4).map(i => (i % 3, i)).reduceByKey(_ + _, 7)
      assert(totals.getNumPartitions == 7)
      assert(totals.collect().sorted.toList == List((0, 30), (1, 22), (2, 26)))
    } finally {
      sc.stop()
    }
  }
}
