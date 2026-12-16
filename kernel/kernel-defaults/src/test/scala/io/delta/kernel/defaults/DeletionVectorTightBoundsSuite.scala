/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.delta.kernel.defaults

import java.io.File
import java.util.{Collections, Optional}

import scala.jdk.CollectionConverters._

import io.delta.kernel.Transaction
import io.delta.kernel.defaults.utils.WriteUtils
import io.delta.kernel.engine.Engine
import io.delta.kernel.expressions.{Column, Literal}
import io.delta.kernel.internal.util.JsonUtils
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.statistics.DataFileStatistics
import io.delta.kernel.types.{IntegerType, StructType}
import io.delta.kernel.utils.CloseableIterable.inMemoryIterable
import io.delta.kernel.utils.DataFileStatus

import org.apache.spark.sql.delta.DeltaLog

import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite

/**
 * Cross-checks the `tightBounds` stats field that Kernel commits against what Spark commits for
 * the same data, for each way a connector can set it: false, true, or omitted.
 */
class DeletionVectorTightBoundsSuite extends AnyFunSuite with WriteUtils {

  private val logicalSchema = new StructType().add("id", IntegerType.INTEGER)
  private val dvEnabled = Map("delta.enableDeletionVectors" -> "true")
  private val mapper = JsonUtils.mapper()

  /** Writes ids 0 to 9 into a single file of a new Spark table. */
  private def writeSparkTable(tablePath: String, enableDeletionVectors: Boolean): Unit = {
    spark.sql(
      s"CREATE TABLE delta.`$tablePath` (id INT) USING delta " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors' = '$enableDeletionVectors')")
    spark.range(0, 10).coalesce(1)
      .select(col("id").cast("int").as("id"))
      .write.format("delta").mode("append").save(tablePath)
  }

  /** Stats for ids 0 to 9, as Spark collects them, with the given tightBounds value. */
  private def idStats(tightBounds: Optional[java.lang.Boolean]): DataFileStatistics =
    new DataFileStatistics(
      10L,
      Map(new Column("id") -> Literal.ofInt(0)).asJava,
      Map(new Column("id") -> Literal.ofInt(9)).asJava,
      Map(new Column("id") -> java.lang.Long.valueOf(0L)).asJava,
      tightBounds)

  /** Creates a Kernel table and commits one add file carrying `stats` through Kernel. */
  private def commitStatsThroughKernel(
      engine: Engine,
      tablePath: String,
      stats: DataFileStatistics,
      tableProperties: Map[String, String]): Unit = {
    val txn = getCreateTxn(engine, tablePath, logicalSchema, tableProperties = tableProperties)
    val txnState = txn.getTransactionState(engine)
    val writeContext = Transaction.getWriteContext(engine, txnState, Collections.emptyMap())
    val filePath = engine.getFileSystemClient.resolvePath(
      writeContext.getTargetDirectory + "/part-0.parquet")
    val fileStatus = new DataFileStatus(filePath, 1000L, 0L, Optional.of(stats))
    val actions = Transaction.generateAppendActions(
      engine,
      txnState,
      toCloseableIterator(Seq(fileStatus).iterator.asJava),
      writeContext)
    commitTransaction(txn, engine, inMemoryIterable(actions))
  }

  /** Reads the stats of the only add file committed to the table. */
  private def singleFileStats(engine: Engine, tablePath: String): String = {
    val stats = collectStatsFromAddFiles(engine, tablePath)
    assert(stats.size === 1)
    stats.head
  }

  private def assertSameStats(kernelStats: String, sparkStats: String): Unit = {
    val kernelTree = mapper.readTree(kernelStats)
    val sparkTree = mapper.readTree(sparkStats)
    assert(kernelTree === sparkTree, s"\nKernel stats: $kernelTree\nSpark stats:  $sparkTree")
  }

  test("tightBounds set to false matches Spark after a delete adds a deletion vector") {
    withTempDirAndEngine { (dir, engine) =>
      val sparkPath = new File(dir, "spark").getAbsolutePath
      val kernelPath = new File(dir, "kernel").getAbsolutePath
      writeSparkTable(sparkPath, enableDeletionVectors = true)

      val sparkPreDeleteStats = DataFileStatistics
        .deserializeFromJson(singleFileStats(engine, sparkPath), logicalSchema)
        .get()
      assert(sparkPreDeleteStats.getTightBounds === Optional.of(true))

      spark.sql(s"DELETE FROM delta.`$sparkPath` WHERE id = 0")
      val sparkFiles = DeltaLog.forTable(spark, sparkPath).update().allFiles.collect()
      assert(sparkFiles.length === 1)
      assert(sparkFiles.head.deletionVector != null)

      val sparkPostDeleteJson = singleFileStats(engine, sparkPath)
      val sparkPostDeleteStats = DataFileStatistics
        .deserializeFromJson(sparkPostDeleteJson, logicalSchema)
        .get()
      assert(sparkPostDeleteStats.getTightBounds === Optional.of(false))

      commitStatsThroughKernel(
        engine,
        kernelPath,
        sparkPreDeleteStats.withoutTightBounds(),
        dvEnabled)
      assertSameStats(singleFileStats(engine, kernelPath), sparkPostDeleteJson)
    }
  }

  test("tightBounds set to true matches Spark on a deletion vector table before any delete") {
    withTempDirAndEngine { (dir, engine) =>
      val sparkPath = new File(dir, "spark").getAbsolutePath
      val kernelPath = new File(dir, "kernel").getAbsolutePath
      writeSparkTable(sparkPath, enableDeletionVectors = true)
      val sparkJson = singleFileStats(engine, sparkPath)

      commitStatsThroughKernel(engine, kernelPath, idStats(Optional.of(true)), dvEnabled)
      val kernelJson = singleFileStats(engine, kernelPath)
      assert(mapper.readTree(kernelJson).path("tightBounds").isBoolean)
      assertSameStats(kernelJson, sparkJson)
    }
  }

  test("omitted tightBounds matches Spark on a table without deletion vectors") {
    withTempDirAndEngine { (dir, engine) =>
      val sparkPath = new File(dir, "spark").getAbsolutePath
      val kernelPath = new File(dir, "kernel").getAbsolutePath
      writeSparkTable(sparkPath, enableDeletionVectors = false)
      val sparkJson = singleFileStats(engine, sparkPath)
      assert(!mapper.readTree(sparkJson).has("tightBounds"))

      commitStatsThroughKernel(engine, kernelPath, idStats(Optional.empty()), Map.empty)
      assertSameStats(singleFileStats(engine, kernelPath), sparkJson)
    }
  }
}
