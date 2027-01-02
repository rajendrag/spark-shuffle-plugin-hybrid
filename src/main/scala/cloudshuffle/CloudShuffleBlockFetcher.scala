package org.apache.spark.shuffle.cloud

import java.io.IOException
import java.nio.ByteBuffer
import java.util.Optional
import java.util.concurrent.{Future, ScheduledThreadPoolExecutor, TimeUnit}

import scala.util.Using
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.network.buffer.{ManagedBuffer, NioManagedBuffer}
import org.apache.spark.network.netty.SparkTransportConf
import org.apache.spark.network.shuffle.{BlockFetchingListener, DownloadFileManager}
import org.apache.spark.shuffle.api.{ShuffleBlockFetcher, ShuffleFetchHandle}
import org.apache.spark.shuffle.api.metadata.BinaryMapOutputMetadata
import org.apache.spark.storage.{BlockId, ShuffleBlockBatchId, ShuffleBlockId}

private[cloud] final class CloudShuffleBlockFetcher(conf: SparkConf, store: ShuffleStore)
    extends ShuffleBlockFetcher {
  private val transport = SparkTransportConf.fromSparkConf(conf, "shuffle")
  private val disk = new FetchDisk(
    conf.getSizeAsBytes("spark.shuffle.cloud.maxLocalFetchDiskUsage", "2g"))
  private val pool = new ScheduledThreadPoolExecutor(4, (r: Runnable) => {
    val thread = new Thread(r, "cloud-shuffle-fetch")
    thread.setDaemon(true)
    thread
  })
  pool.setRemoveOnCancelPolicy(true)

  private val hybrid = conf.contains(HybridMetadata.key)

  override def shouldFetchBlock(
      shuffleId: Int,
      mapId: Long,
      reduceId: Int,
      metadata: Optional[BinaryMapOutputMetadata]): Boolean = {
    if (!hybrid && !metadata.isPresent) true
    else reduceId >= HybridMetadata.firstExternal(metadata)
  }

  override def close(): Unit = pool.shutdownNow()

  override def fetchBlocks(
      ids: Array[String],
      listener: BlockFetchingListener,
      manager: DownloadFileManager,
      memory: Long): ShuffleFetchHandle = {
    val request = new Request(ids, listener, manager, memory)
    request.submit(0)
    request
  }

  private final class Request(
      ids: Array[String],
      listener: BlockFetchingListener,
      manager: DownloadFileManager,
      private var memory: Long) extends Runnable with ShuffleFetchHandle {
    @volatile private var cancelled = false
    private var work: Future[_] = _
    private var position = 0
    private var waitingSince = 0L
    private var range: Option[(Path, Long, Long)] = None

    def submit(delayMs: Long): Unit = synchronized {
      if (!cancelled) work = pool.schedule(this, delayMs, TimeUnit.MILLISECONDS)
    }

    override def cancel(): Unit = synchronized {
      cancelled = true
      if (work != null) work.cancel(true)
    }

    override def run(): Unit = {
      try {
        while (!cancelled && position < ids.length) {
          val id = ids(position)
          if (range.isEmpty) range = Some(resolve(id))
          val (path, start, length) = range.get
          val buffer = if (length <= memory && length < Int.MaxValue - 8L) {
            memory -= length
            val bytes = new Array[Byte](length.toInt)
            Using.resource(store.fs.open(path)) { in =>
              in.readFully(start, bytes)
            }
            new NioManagedBuffer(ByteBuffer.wrap(bytes))
          } else if (disk.tryReserve(length)) {
            disk.stage(length, manager, transport) { channel =>
              Using.resource(store.fs.open(path)) { in =>
                in.seek(start)
                val bytes = new Array[Byte](math.min(65536L, length).toInt)
                var left = length
                while (left > 0) {
                  if (cancelled) throw new IOException("Cancelled shuffle download")
                  val count = math.min(left, bytes.length.toLong).toInt
                  in.readFully(bytes, 0, count)
                  val chunk = ByteBuffer.wrap(bytes, 0, count)
                  while (chunk.hasRemaining) channel.write(chunk)
                  left -= count
                }
              }
            }
          } else {
            // Yield the worker to other tasks. Never wait on disk from the task thread.
            if (waitingSince == 0) waitingSince = System.nanoTime()
            if (System.nanoTime() - waitingSince > TimeUnit.MINUTES.toNanos(2)) {
              throw new IOException(s"Timed out reserving $length bytes of shuffle fetch disk")
            }
            submit(25)
            return
          }
          try {
            if (!cancelled) listener.onBlockFetchSuccess(id, buffer)
          } finally {
            buffer.release()
          }
          position += 1
          range = None
          waitingSince = 0L
        }
      } catch {
        case e: InterruptedException => fail(e)
        case NonFatal(e) => fail(e)
      }
    }

    private def fail(error: Throwable): Unit = {
      while (!cancelled && position < ids.length) {
        listener.onBlockFetchFailure(ids(position), error)
        position += 1
      }
    }
  }

  private def resolve(id: String): (Path, Long, Long) = {
    val (shuffleId, mapId, first, until) = BlockId(id) match {
      case ShuffleBlockId(shuffle, map, reduce) => (shuffle, map, reduce, reduce + 1)
      case ShuffleBlockBatchId(shuffle, map, start, end) => (shuffle, map, start, end)
      case _ => throw new IOException(s"Unsupported shuffle block $id")
    }
    if (first < 0 || until <= first) throw new IOException(s"Invalid partition range for $id")
    Using.resource(store.fs.open(store.index(shuffleId, mapId))) { in =>
      in.seek(first.toLong * 8)
      val start = in.readLong()
      if (until != first + 1) in.seek(until.toLong * 8)
      val end = in.readLong()
      if (start < 0 || end <= start) throw new IOException(s"Invalid offsets for $id")
      (store.data(shuffleId, mapId), start, end - start)
    }
  }
}
