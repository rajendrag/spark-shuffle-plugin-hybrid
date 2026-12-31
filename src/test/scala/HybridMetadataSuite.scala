package org.apache.spark.shuffle.cloud

import java.nio.file.Files
import java.util.{Optional, UUID}

import org.apache.spark.SparkConf
import org.apache.spark.shuffle.api.metadata.BinaryMapOutputMetadata
import org.scalatest.funsuite.AnyFunSuite

class HybridMetadataSuite extends AnyFunSuite {
  test("routing follows the committed attempt even when the configured boundary differs") {
    val dir = Files.createTempDirectory("hybrid-routing")
    val conf = new SparkConf(false).set(HybridMetadata.key, "6")
      .set("spark.shuffle.cloud.storage.uri", dir.toUri.toString)
    val store = new ShuffleStore(conf, UUID.randomUUID().toString)
    val fetcher = new CloudShuffleBlockFetcher(conf, store)
    try {
      val metadata = Optional.of(HybridMetadata.encode(2))
      assert(!fetcher.shouldFetchBlock(1, 10002L, 1, metadata))
      assert(fetcher.shouldFetchBlock(1, 10002L, 2, metadata))
      intercept[IllegalArgumentException] {
        fetcher.shouldFetchBlock(1, 10002L, 2, Optional.empty())
      }
    } finally {
      fetcher.close()
      store.fs.delete(store.root, true)
      Files.deleteIfExists(dir)
    }
  }

  test("reject malformed lengths, unknown versions and negative boundaries") {
    Seq(Array[Byte](1), Array[Byte](2, 0, 0, 0, 0), Array[Byte](1, -1, -1, -1, -1))
      .foreach { bytes =>
        intercept[IllegalArgumentException] {
          HybridMetadata.firstExternal(Optional.of(new BinaryMapOutputMetadata(bytes)))
        }
      }
  }
}
