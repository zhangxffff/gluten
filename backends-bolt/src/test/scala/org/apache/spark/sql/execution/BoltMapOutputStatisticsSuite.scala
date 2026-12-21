/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.execution

import org.apache.gluten.backendsapi.bolt.BoltSparkPlanExecApi
import org.apache.gluten.config.BoltConfig
import org.apache.gluten.execution.BoltWholeStageTransformerSuite

import org.apache.spark.{FutureAction, SparkConf}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.internal.SQLConf

import scala.concurrent.{Await, CanAwait, ExecutionContext, Future, Promise}
import scala.concurrent.duration._
import scala.util.{Success, Try}

class BoltMapOutputStatisticsSuite extends BoltWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.partitions", "6")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.sql.adaptive.enabled", "true")
      .set(BoltConfig.USE_BOLT_MEMORY_MANAGER.key, "true")
  }

  private def metricWithValue(v: Long): SQLMetric = {
    val metric = new SQLMetric("size")
    metric.set(v)
    metric
  }

  private def runAndCaptureMapStats(
      targetRatio: Double,
      maxScale: Double,
      preferCellShuffle: Boolean): (Array[Long], Long) = {
    var result: (Array[Long], Long) = null
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "6",
      SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "6",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      BoltConfig.PREFER_CELL_SHUFFLE.key -> preferCellShuffle.toString,
      BoltConfig.COLUMNAR_SHUFFLE_AQE_TARGET_COMPRESSION_RATIO.key -> targetRatio.toString,
      BoltConfig.COLUMNAR_SHUFFLE_AQE_MAX_SCALE_FACTOR.key -> maxScale.toString
    ) {
      // Highly compressible payload (constant strings + low-cardinality keys) with guaranteed
      // empty partitions so we verify both high-ratio scaling and strict 0L preservation.
      val df = spark
        .range(0, 20000, 1, 4)
        .selectExpr(
          "cast(id % 2 as int) as k",
          "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' as s1",
          "'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' as s2",
          "cast(id % 4 as long) as v"
        )
        .repartition(6, org.apache.spark.sql.functions.col("k"))
      assert(df.collect().length == 20000)
      val exchanges = collect(df.queryExecution.executedPlan) {
        case e: ColumnarShuffleExchangeExec => e
      }
      assert(exchanges.size == 1, df.queryExecution.executedPlan.toString)
      val exchange = exchanges.head
      val stats = Await.result(exchange.mapOutputStatisticsFuture, 2.minutes)
      assert(stats != null)
      result = (stats.bytesByPartitionId.clone(), exchange.metrics("dataSize").value)
    }
    result
  }

  test("AQE MapOutputStatistics config defaults and validation") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    assert(conf.columnarShuffleAqeTargetCompressionRatio == 3.0)
    assert(conf.columnarShuffleAqeMaxScaleFactor == 4.0)

    sqlConf.setConfString(BoltConfig.COLUMNAR_SHUFFLE_AQE_TARGET_COMPRESSION_RATIO.key, "0.0")
    assert(conf.columnarShuffleAqeTargetCompressionRatio == 0.0)
    sqlConf.setConfString(BoltConfig.COLUMNAR_SHUFFLE_AQE_MAX_SCALE_FACTOR.key, "1.0")
    assert(conf.columnarShuffleAqeMaxScaleFactor == 1.0)

    Seq("-0.1", "NaN", "Infinity", "-Infinity").foreach {
      invalid =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(
            BoltConfig.COLUMNAR_SHUFFLE_AQE_TARGET_COMPRESSION_RATIO.key,
            invalid)
        }
    }
    Seq("0.9", "0.0", "-1.0", "NaN", "Infinity", "-Infinity").foreach {
      invalid =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(BoltConfig.COLUMNAR_SHUFFLE_AQE_MAX_SCALE_FACTOR.key, invalid)
        }
    }
  }

  test("scaleMapOutputStatistics enforces zero preservation, immutability, cap, and retry guard") {
    val original = Array(0L, 100L, 250L, 0L, 150L)

    // Ratio <= targetCompressionRatio returns the exact input array untouched.
    val lowRatio = BoltSparkPlanExecApi.scaleMapOutputStatistics(
      original,
      Map("dataSize" -> metricWithValue(1500L)),
      targetCompressionRatio = 3.0,
      maxScaleFactor = 4.0)
    assert(lowRatio eq original)

    // Ratio = 6.0 with target = 3.0 -> scale = 2.0, new array allocated, 0L preserved.
    val scaled2x = BoltSparkPlanExecApi.scaleMapOutputStatistics(
      original,
      Map("dataSize" -> metricWithValue(3000L)),
      targetCompressionRatio = 3.0,
      maxScaleFactor = 4.0)
    assert(scaled2x ne original)
    assert(original.sameElements(Array(0L, 100L, 250L, 0L, 150L)))
    assert(scaled2x.sameElements(Array(0L, 200L, 500L, 0L, 300L)))

    // Extreme compression ratio is capped by maxScaleFactor.
    val capped = BoltSparkPlanExecApi.scaleMapOutputStatistics(
      original,
      Map("dataSize" -> metricWithValue(1000000L)),
      targetCompressionRatio = 3.0,
      maxScaleFactor = 3.5)
    assert(capped.sameElements(Array(0L, 350L, 875L, 0L, 525L)))

    // Stage retry double-counting guard: dataSize and SHUFFLE_BYTES_WRITTEN both doubled,
    // while deduplicated compressedSum stayed 500 -> effective ratio remains 3.0 (no scaling).
    val retryGuarded = BoltSparkPlanExecApi.scaleMapOutputStatistics(
      original,
      Map(
        "dataSize" -> metricWithValue(3000L),
        SQLShuffleWriteMetricsReporter.SHUFFLE_BYTES_WRITTEN -> metricWithValue(1000L)
      ),
      targetCompressionRatio = 3.0,
      maxScaleFactor = 4.0
    )
    assert(retryGuarded eq original)

    // Disabled thresholds, missing dataSize, empty/all-zero inputs return input unchanged.
    assert(
      BoltSparkPlanExecApi.scaleMapOutputStatistics(
        original,
        Map("dataSize" -> metricWithValue(5000L)),
        targetCompressionRatio = 0.0,
        maxScaleFactor = 4.0) eq original)
    assert(
      BoltSparkPlanExecApi.scaleMapOutputStatistics(
        original,
        Map("dataSize" -> metricWithValue(5000L)),
        targetCompressionRatio = 3.0,
        maxScaleFactor = 1.0) eq original)
    assert(
      BoltSparkPlanExecApi.scaleMapOutputStatistics(
        original,
        Map.empty,
        targetCompressionRatio = 3.0,
        maxScaleFactor = 4.0) eq original)
    val allZero = Array(0L, 0L)
    assert(
      BoltSparkPlanExecApi.scaleMapOutputStatistics(
        allZero,
        Map("dataSize" -> metricWithValue(5000L)),
        targetCompressionRatio = 3.0,
        maxScaleFactor = 4.0) eq allZero)

    // Overflow clamping to Long.MaxValue.
    val nearMax = Array(0L, Long.MaxValue / 2 + 100L)
    val clamped = BoltSparkPlanExecApi.scaleMapOutputStatistics(
      nearMax,
      Map("dataSize" -> metricWithValue(Long.MaxValue)),
      targetCompressionRatio = 0.5,
      maxScaleFactor = 4.0)
    assert(clamped(0) == 0L)
    assert(clamped(1) == Long.MaxValue)
  }

  test("MappedFutureAction preserves FutureAction cancellation and transforms result") {
    val promise = Promise[Int]()
    var cancelCalls = 0
    val stubAction = new FutureAction[Int] {
      override def cancel(): Unit = {
        cancelCalls += 1
      }
      def cancel(reason: Option[String]): Unit = cancel()
      override def isCancelled: Boolean = cancelCalls > 0
      override def jobIds: Seq[Int] = Seq(42, 43)
      override def isCompleted: Boolean = promise.future.isCompleted
      override def value: Option[Try[Int]] = promise.future.value
      override def onComplete[U](func: Try[Int] => U)(implicit executor: ExecutionContext): Unit =
        promise.future.onComplete(func)
      override def ready(atMost: Duration)(implicit permit: CanAwait): this.type = {
        promise.future.ready(atMost)
        this
      }
      override def result(atMost: Duration)(implicit permit: CanAwait): Int =
        promise.future.result(atMost)
      override def transform[S](f: Try[Int] => Try[S])(implicit
          executor: ExecutionContext): Future[S] =
        promise.future.transform(f)
      override def transformWith[S](f: Try[Int] => Future[S])(implicit
          executor: ExecutionContext): Future[S] =
        promise.future.transformWith(f)
    }

    val wrapped = new BoltSparkPlanExecApi.MappedFutureAction[Int, Int](stubAction, _ * 10)
    assert(wrapped.isInstanceOf[FutureAction[_]])
    assert(wrapped.jobIds == Seq(42, 43))
    assert(!wrapped.isCancelled)
    assert(!wrapped.isCompleted)
    assert(wrapped.value.isEmpty)

    wrapped.cancel()
    assert(wrapped.isCancelled)
    assert(cancelCalls == 1)
    wrapped.cancel(Some("aqe cancelled"))
    assert(cancelCalls == 2)

    promise.success(7)
    assert(wrapped.isCompleted)
    assert(wrapped.value.contains(Success(70)))
    assert(Await.result(wrapped, 5.seconds) == 70)
  }

  for (preferCell <- Seq(true, false)) {
    test(s"AQE MapOutputStatistics scales high-compression shuffle (preferCell=$preferCell)") {
      val (unscaled, unscaledDataSize) =
        runAndCaptureMapStats(targetRatio = 0.0, maxScale = 4.0, preferCellShuffle = preferCell)
      val (scaled, scaledDataSize) =
        runAndCaptureMapStats(targetRatio = 3.0, maxScale = 4.0, preferCellShuffle = preferCell)

      assert(unscaledDataSize > 0L)
      assert(scaledDataSize == unscaledDataSize)
      assert(unscaled.length == scaled.length)

      val unscaledSum = unscaled.sum
      val scaledSum = scaled.sum
      assert(unscaledSum > 0L)
      assert(
        unscaledDataSize.toDouble / unscaledSum.toDouble > 3.0,
        s"Expected high compression ratio (>3x) for test dataset, got dataSize=$unscaledDataSize " +
          s"compressedSum=$unscaledSum"
      )
      assert(
        scaledSum > unscaledSum,
        s"scaledSum=$scaledSum should exceed unscaledSum=$unscaledSum")
      assert(scaledSum <= unscaledSum * 4L + unscaled.length)

      // Strict zero preservation for empty partitions and monotonic scaling for non-empty ones.
      assert(unscaled.contains(0L), s"Expected at least one empty partition: ${unscaled.toSeq}")
      unscaled.zip(scaled).foreach {
        case (raw, adj) =>
          if (raw == 0L) {
            assert(adj == 0L)
          } else {
            assert(adj > raw)
          }
      }
    }
  }
}
