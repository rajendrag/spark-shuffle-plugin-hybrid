package org.apache.spark.shuffle.cloud

import java.io.{IOException, InputStream}
import java.nio.ByteBuffer
import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.network.buffer.ManagedBuffer
import org.apache.spark.network.shuffle._
import org.apache.spark.network.util.TransportConf
import org.apache.spark.shuffle.api.ShuffleBlockFetcher

/** One per executor. Reservations cover partial, queued and actively read files. */
private[cloud] final class FetchDisk(limit: Long) {
  require(limit >= 0, "spark.shuffle.cloud.maxLocalFetchDiskUsage must be non-negative")
  private var used = 0L
  def reserved: Long = synchronized { used }

  def tryReserve(bytes: Long): Boolean = synchronized {
    require(bytes > 0)
    if (bytes > limit) {
      throw new IOException(s"Shuffle block requires $bytes bytes, exceeding " +
        s"spark.shuffle.cloud.maxLocalFetchDiskUsage=$limit")
    }
    if (bytes > limit - used) false
    else {
      used += bytes
      true
    }
  }

  private def release(bytes: Long): Unit = synchronized {
    require(bytes <= used)
    used -= bytes
  }

  // The caller transfers its reservation here, including on creation or write failure.
  def stage(
      bytes: Long,
      manager: DownloadFileManager,
      transport: TransportConf)(
      write: DownloadFileWritableChannel => Unit): ManagedBuffer = {
    val file = try manager.createTempFile(transport) catch {
      case t: Throwable =>
        release(bytes)
        throw t
    }
    val owned = new DownloadFile {
      private var deleted = false
      override def path(): String = file.path()
      override def openForWriting(): DownloadFileWritableChannel = file.openForWriting()
      override def delete(): Boolean = synchronized {
        if (!deleted && (file.delete() || Files.notExists(Paths.get(path())))) {
          deleted = true
          release(bytes)
        }
        deleted
      }
    }

    def discard(): Unit = {
      if (owned.delete()) manager.unregisterTempFileToClean(owned)
      else if (!manager.registerTempFileToClean(owned)) {
        throw new IOException(s"Cannot delete shuffle file ${owned.path()}")
      }
    }

    var delivered = false
    try {
      val channel = owned.openForWriting()
      val buffer = try {
        write(channel)
        channel.closeAndRead()
      } finally {
        if (channel.isOpen) channel.close()
      }
      if (!manager.registerTempFileToClean(owned)) {
        buffer.release()
        throw new IOException("Shuffle task completed during download")
      }
      delivered = true
      new StagedBuffer(buffer, () => discard())
    } finally {
      if (!delivered) discard()
    }
  }
}

private final class StagedBuffer(delegate: ManagedBuffer, discard: () => Unit)
    extends ShuffleBlockFetcher.DiskBuffer {
  private val refs = new AtomicInteger(1)
  override def size(): Long = delegate.size()
  // Early task completion can release the current result before stream exhaustion.
  // Close the descriptor before unlinking so the filesystem actually reclaims the space.
  private var input: InputStream = _
  override def createInputStream(): InputStream = synchronized {
    require(refs.get() > 0 && input == null)
    input = delegate.createInputStream()
    input
  }
  override def nioByteBuffer(): ByteBuffer = delegate.nioByteBuffer()
  override def convertToNetty(): AnyRef = delegate.convertToNetty()
  override def convertToNettyForSsl(): AnyRef = delegate.convertToNettyForSsl()

  override def retain(): ManagedBuffer = {
    require(refs.getAndUpdate(n => if (n > 0) n + 1 else 0) > 0)
    this
  }

  override def release(): ManagedBuffer = {
    val remaining = refs.decrementAndGet()
    require(remaining >= 0)
    if (remaining == 0) {
      try {
        synchronized {
          if (input != null) input.close()
        }
      } finally {
        try delegate.release() finally discard()
      }
    }
    this
  }
}
