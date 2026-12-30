package cloudshuffle

import org.apache.spark.shuffle.api.metadata.MapOutputCommitMessage
import org.scalatest.funsuite.AnyFunSuite

class CommitContractSuite extends AnyFunSuite {
  test("Spark commit messages preserve empty partitions and 64-bit lengths") {
    val lengths = Array(0L, Int.MaxValue.toLong + 1, 0L, 17L)
    val message = MapOutputCommitMessage.of(lengths.clone())
    assert(message.getPartitionLengths.sameElements(lengths))
    assert(!message.getMapOutputMetadata.isPresent)
  }
}
