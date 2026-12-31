package org.apache.spark.shuffle.cloud

import java.nio.ByteBuffer
import java.util.Optional

import org.apache.spark.TaskContext
import org.apache.spark.shuffle.api.{ShuffleMapOutputWriter, ShufflePartitionWriter}
import org.apache.spark.shuffle.api.metadata.{BinaryMapOutputMetadata, MapOutputCommitMessage}

/** Only this plugin interprets the payload. Partition IDs are absolute, including empty slots. */
private[cloud] object HybridMetadata {
  val key = "spark.shuffle.cloud.firstExternalPartition"
  private val Version: Byte = 1

  def encode(first: Int): BinaryMapOutputMetadata = {
    require(first >= 0)
    new BinaryMapOutputMetadata(ByteBuffer.allocate(5).put(Version).putInt(first).array())
  }

  def firstExternal(metadata: Optional[BinaryMapOutputMetadata]): Int = {
    require(metadata.isPresent, "Missing hybrid shuffle metadata")
    val bytes = metadata.get().asReadOnlyBuffer()
    require(bytes.remaining() == 5 && bytes.get() == Version, "Invalid hybrid shuffle metadata")
    val first = bytes.getInt()
    require(first >= 0, "Invalid hybrid shuffle partition boundary")
    first
  }
}

/** Commit both full-width indexes before publishing the combined lengths and routing boundary. */
private[cloud] final class HybridMapWriter(
    first: Int,
    local: Option[ShuffleMapOutputWriter],
    cloud: Option[ShuffleMapOutputWriter]) extends ShuffleMapOutputWriter {
  private var finished = false

  Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit] { _ =>
    if (!finished) abort(null)
  })

  override def getPartitionWriter(id: Int): ShufflePartitionWriter = {
    val writer = if (id < first) local else cloud
    writer.get.getPartitionWriter(id)
  }

  override def commitAllPartitions(checksums: Array[Long]): MapOutputCommitMessage = {
    require(!finished)
    val remoteLengths = cloud.map(_.commitAllPartitions(checksums).getPartitionLengths)
    val localLengths = local.map(_.commitAllPartitions(checksums).getPartitionLengths)
    val lengths = (localLengths, remoteLengths) match {
      case (Some(left), Some(right)) =>
        require(left.length == right.length)
        Array.tabulate(left.length)(i => if (i < first) left(i) else right(i))
      case _ => localLengths.orElse(remoteLengths).get
    }
    finished = true
    MapOutputCommitMessage.of(lengths, HybridMetadata.encode(first))
  }

  override def abort(error: Throwable): Unit = {
    if (!finished) {
      finished = true
      try local.foreach(_.abort(error)) finally cloud.foreach(_.abort(error))
    }
  }
}
