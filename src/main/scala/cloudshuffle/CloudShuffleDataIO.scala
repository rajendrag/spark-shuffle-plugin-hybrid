package org.apache.spark.shuffle.cloud

import java.io.OutputStream
import java.util.{Collections, Map => JMap, Optional, UUID}

import scala.util.Using

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.shuffle.api._
import org.apache.spark.shuffle.api.metadata.MapOutputCommitMessage
import org.apache.spark.shuffle.sort.io.LocalDiskShuffleExecutorComponents

final class CloudShuffleDataIO(conf: SparkConf) extends ShuffleDataIO {
  require(!conf.getBoolean("spark.shuffle.useOldFetchProtocol", false),
    "External shuffle requires attempt-specific map IDs")
  require(!conf.getBoolean("spark.shuffle.push.enabled", false),
    "External shuffle does not support push-based shuffle")

  private val boundary = conf.getOption(HybridMetadata.key).map(_.toInt)
  require(boundary.forall(_ >= 0), s"${HybridMetadata.key} must be non-negative")

  override def driver(): ShuffleDriverComponents = new ShuffleDriverComponents {
    private val run = UUID.randomUUID().toString
    private val store = new ShuffleStore(conf, run)

    override def initializeApplication(): JMap[String, String] =
      Collections.singletonMap("run", run)

    override def removeShuffle(id: Int, blocking: Boolean): Unit =
      store.fs.delete(store.shuffle(id), true)

    override def cleanupApplication(): Unit = store.fs.delete(store.root, true)
  }

  override def executor(): ShuffleExecutorComponents = new ShuffleExecutorComponents {
    private var store: ShuffleStore = _
    private val local = boundary.filter(_ > 0).map(_ => new LocalDiskShuffleExecutorComponents(conf))

    override def initializeExecutor(
        appId: String, execId: String, configs: JMap[String, String]): Unit = {
      store = new ShuffleStore(conf, configs.get("run"))
      local.foreach(_.initializeExecutor(appId, execId, configs))
    }

    override def createShuffleBlockFetcher(): Optional[ShuffleBlockFetcher] =
      Optional.of(new CloudShuffleBlockFetcher(conf, store))

    override def createMapOutputWriter(
        shuffleId: Int, mapId: Long, partitions: Int): ShuffleMapOutputWriter = {
      def cloud = new CloudMapWriter(store, shuffleId, mapId, partitions)
      boundary match {
        case None => cloud
        case Some(value) =>
          val first = math.min(value, partitions)
          val native = local.map(_.createMapOutputWriter(shuffleId, mapId, partitions))
          new HybridMapWriter(first, native, Option.when(first < partitions)(cloud))
      }
    }
  }
}

private[cloud] final class ShuffleStore(conf: SparkConf, run: String) {
  private val base = new Path(conf.get("spark.shuffle.cloud.storage.uri"))
  require(base.isAbsolute && base.toUri.getScheme != null, "Expected absolute storage URI")
  val root = new Path(base, UUID.fromString(run).toString)
  val fs: FileSystem = root.getFileSystem(SparkHadoopUtil.get.newConfiguration(conf))
  def shuffle(id: Int): Path = new Path(root, s"shuffle-$id")
  def data(id: Int, map: Long): Path = new Path(shuffle(id), s"$map.data")
  def index(id: Int, map: Long): Path = new Path(shuffle(id), s"$map.index")
}

private final class CloudMapWriter(store: ShuffleStore, id: Int, map: Long, partitions: Int)
    extends ShuffleMapOutputWriter {
  private val data = store.data(id, map)
  private val index = store.index(id, map)
  private val lengths = new Array[Long](partitions)
  private var committed = false
  private var aborted = false
  private var last = -1
  private val out = store.fs.create(data, false)

  Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit] { _ =>
    if (!committed) abort(null)
  })

  override def getPartitionWriter(part: Int): ShufflePartitionWriter = {
    require(part > last && part < partitions)
    last = part
    val start = out.getPos
    new ShufflePartitionWriter {
      override def openStream(): OutputStream = new OutputStream {
        override def write(b: Int): Unit = out.write(b)
        override def write(b: Array[Byte], off: Int, len: Int): Unit = out.write(b, off, len)
        override def close(): Unit = lengths(part) = out.getPos - start
      }
      override def getNumBytesWritten(): Long = out.getPos - start
    }
  }

  override def commitAllPartitions(checksums: Array[Long]): MapOutputCommitMessage = {
    require(!aborted && !committed)
    require(lengths.sum == out.getPos, "Incomplete shuffle partition accounting")
    out.close()
    // Offsets first, then the optional Spark partition checksums.
    Using.resource(store.fs.create(index, false)) { stream =>
      var offset = 0L
      stream.writeLong(offset)
      lengths.foreach { length =>
        offset += length
        stream.writeLong(offset)
      }
      checksums.foreach(stream.writeLong)
    }
    committed = true
    MapOutputCommitMessage.of(lengths)
  }

  override def abort(error: Throwable): Unit = {
    if (!committed && !aborted) {
      aborted = true
      try out.close() finally {
        store.fs.delete(index, false)
        store.fs.delete(data, false)
      }
    }
  }
}
