package org.apache.spark.shuffle.cloud

import java.io.{File, IOException}
import java.nio.ByteBuffer
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

import scala.collection.mutable
import scala.util.Using

import org.apache.spark.SparkConf
import org.apache.spark.network.buffer.ManagedBuffer
import org.apache.spark.network.netty.SparkTransportConf
import org.apache.spark.network.shuffle._
import org.apache.spark.network.util.TransportConf
import org.scalatest.funsuite.AnyFunSuite

class FetchDiskSuite extends AnyFunSuite {
  private val conf = new SparkConf(false)
  private val transport = SparkTransportConf.fromSparkConf(conf, "shuffle")

  private class FilesForTask extends DownloadFileManager {
    val registered = mutable.Set.empty[DownloadFile]
    @volatile var last: File = _
    var reject = false
    var failDelete = false

    override def createTempFile(tc: TransportConf): DownloadFile = {
      last = File.createTempFile("fetch-disk-test", ".tmp")
      new SimpleDownloadFile(last, tc) {
        override def delete(): Boolean = !failDelete && super.delete()
      }
    }
    override def registerTempFileToClean(file: DownloadFile): Boolean = synchronized {
      if (!reject) registered += file
      !reject
    }
    override def unregisterTempFileToClean(file: DownloadFile): Boolean = synchronized {
      registered.remove(file)
    }
  }

  test("files occupy the executor budget until the final reference is released") {
    val disk = new FetchDisk(8)
    val files = new FilesForTask
    assert(disk.tryReserve(8))
    val buf = disk.stage(8, files, transport)(_.write(ByteBuffer.allocate(8)))
    buf.retain()
    buf.release()
    assert(!disk.tryReserve(1))
    assert(files.last.length() == 8)
    buf.release()
    assert(!files.last.exists())
    assert(files.registered.isEmpty)
    assert(disk.reserved == 0)
    assert(disk.tryReserve(8))
  }

  test("reject oversized blocks immediately without leaking a reservation") {
    val disk = new FetchDisk(3)
    val error = intercept[IOException](disk.tryReserve(4))
    assert(error.getMessage.contains("maxLocalFetchDiskUsage=3"))
    assert(disk.reserved == 0)
  }

  test("partial downloads and rejected registrations delete their files") {
    val disk = new FetchDisk(8)
    val files = new FilesForTask
    for (reject <- Seq(false, true)) {
      files.reject = reject
      assert(disk.tryReserve(8))
      intercept[IOException] {
        disk.stage(8, files, transport) { channel =>
          channel.write(ByteBuffer.allocate(4))
          if (!reject) throw new IOException("short download")
        }
      }
      assert(!files.last.exists())
      assert(files.registered.isEmpty)
      assert(disk.reserved == 0)
    }
  }

  test("failed deletion holds budget until task cleanup succeeds") {
    val disk = new FetchDisk(8)
    val files = new FilesForTask
    assert(disk.tryReserve(8))
    val buf = disk.stage(8, files, transport)(_.write(ByteBuffer.allocate(8)))
    files.failDelete = true
    buf.release()
    assert(!disk.tryReserve(1))
    files.failDelete = false
    val file = files.registered.head
    assert(file.delete())
    assert(file.delete())
    assert(disk.reserved == 0)
  }

  test("batch fetch uses exclusive offsets, preserves the ID and charges the full range") {
    val dir = Files.createTempDirectory("fetch-batch")
    val config = new SparkConf(false)
      .set("spark.shuffle.cloud.storage.uri", dir.toUri.toString)
      .set("spark.shuffle.cloud.maxLocalFetchDiskUsage", "8b")
    val store = new ShuffleStore(config, UUID.randomUUID().toString)
    val fetcher = new CloudShuffleBlockFetcher(config, store)
    val results = new LinkedBlockingQueue[(String, Either[Throwable, ManagedBuffer])]()
    val listener = new BlockFetchingListener {
      override def onBlockFetchSuccess(id: String, buffer: ManagedBuffer): Unit =
        results.add(id -> Right(buffer.retain()))
      override def onBlockFetchFailure(id: String, error: Throwable): Unit =
        results.add(id -> Left(error))
    }
    def fetch(id: String, memory: Long): Either[Throwable, ManagedBuffer] = {
      fetcher.fetchBlocks(Array(id), listener, new FilesForTask, memory)
      val (actual, result) = results.poll(10, TimeUnit.SECONDS)
      assert(actual == id)
      result
    }
    try {
      Using.resource(store.fs.create(store.data(1, 2))) { out =>
        Seq(10, 20, 30, 40).foreach(out.writeInt)
      }
      Using.resource(store.fs.create(store.index(1, 2))) { out =>
        Seq(0L, 4L, 8L, 12L, 16L).foreach(out.writeLong)
      }
      for (memory <- Seq(8L, 0L)) {
        val buffer = fetch("shuffle_1_2_1_3", memory).toOption.get
        try {
          val bytes = buffer.nioByteBuffer()
          assert(bytes.remaining() == 8 && bytes.getInt() == 20 && bytes.getInt() == 30)
        } finally buffer.release()
      }
      assert(fetch("shuffle_1_2_0_3", 0L).left.toOption.get.getMessage.contains("exceeding"))
      assert(fetch("shuffle_1_2_2_2", 8L).isLeft)
      assert(results.isEmpty)
    } finally {
      fetcher.close()
      store.fs.delete(store.root, true)
      Files.delete(dir)
    }
  }

  test("concurrent requests share a disk cap and a cancelled waiter cannot consume it") {
    val dir = Files.createTempDirectory("fetch-requests")
    val config = new SparkConf(false)
      .set("spark.shuffle.cloud.storage.uri", dir.toUri.toString)
      .set("spark.shuffle.cloud.maxLocalFetchDiskUsage", "8b")
    val store = new ShuffleStore(config, UUID.randomUUID().toString)
    val fetcher = new CloudShuffleBlockFetcher(config, store)
    val results = new LinkedBlockingQueue[Either[Throwable, ManagedBuffer]]()
    val listener = new BlockFetchingListener {
      override def onBlockFetchSuccess(id: String, buffer: ManagedBuffer): Unit =
        results.add(Right(buffer.retain()))
      override def onBlockFetchFailure(id: String, error: Throwable): Unit =
        results.add(Left(error))
    }
    def submit() = fetcher.fetchBlocks(Array("shuffle_1_2_0"), listener, new FilesForTask, 1L)
    try {
      Using.resource(store.fs.create(store.data(1, 2)))(_.writeLong(73))
      Using.resource(store.fs.create(store.index(1, 2))) { out =>
        out.writeLong(0)
        out.writeLong(8)
      }
      submit()
      val first = results.poll(10, TimeUnit.SECONDS).toOption.get
      assert(first.isInstanceOf[org.apache.spark.shuffle.api.ShuffleBlockFetcher.DiskBuffer])
      val cancelled = submit()
      assert(results.poll(150, TimeUnit.MILLISECONDS) == null)
      cancelled.cancel()
      submit()
      assert(results.poll(150, TimeUnit.MILLISECONDS) == null)
      first.release()
      val next = results.poll(10, TimeUnit.SECONDS).toOption.get
      assert(next.nioByteBuffer().getLong() == 73L)
      next.release()
      assert(results.poll(150, TimeUnit.MILLISECONDS) == null)
    } finally {
      fetcher.close()
      store.fs.delete(store.root, true)
      Files.delete(dir)
    }
  }
}
