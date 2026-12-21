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
package org.apache.gluten.execution

import org.apache.gluten.config.BoltConfig

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.plans.physical.RoundRobinPartitioning
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class BoltCellShuffleSuite extends BoltWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.partitions", "4")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.sql.adaptive.enabled", "false")
      .set(BoltConfig.USE_BOLT_MEMORY_MANAGER.key, "true")
  }

  private val inputSchema = StructType(
    Seq(
      StructField("id", LongType, nullable = false),
      StructField("k", LongType, nullable = false),
      StructField("s", StringType),
      StructField("a", ArrayType(LongType, containsNull = true)),
      StructField("m", MapType(StringType, LongType, valueContainsNull = true)),
      StructField(
        "st",
        StructType(
          Seq(StructField("value", LongType, nullable = false), StructField("label", StringType))))
    ))

  private val inputRows = (0L until 240L).map {
    id =>
      val text = if (id % 5 == 0) null else s"value-${id % 3}"
      val array: Seq[java.lang.Long] = if (id % 6 == 0) {
        null
      } else if (id % 6 == 1) {
        Seq.empty
      } else {
        Seq(Long.box(id), null, Long.box(-id))
      }
      val map: Map[String, java.lang.Long] = if (id % 6 == 0) {
        null
      } else if (id % 6 == 1) {
        Map.empty
      } else {
        Map("id" -> Long.box(id), "missing" -> null)
      }
      val struct = if (id % 4 == 0) null else Row(id, null)
      Row(id, id % 7, text, array, map, struct)
  }

  private def nestedInput(): DataFrame = {
    spark
      .createDataFrame(spark.sparkContext.parallelize(inputRows, 4), inputSchema)
      .filter(col("id") >= 0)
  }

  private def aggregate(input: DataFrame): DataFrame = {
    input
      .groupBy("k")
      .agg(sum("id"), count("s"), sum(size(col("a"))), sum(size(col("m"))), count("st"))
  }

  private def expectedAggregate(): Seq[Row] = {
    var grouped = Seq.empty[Row]
    withSQLConf(vanillaSparkConfs(): _*) {
      grouped = aggregate(nestedInput()).collect().toSeq
    }
    grouped
  }

  private def checkCellResult(input: DataFrame, expected: Seq[Row]): Unit = {
    checkAnswer(input, expected)
    val plan = input.queryExecution.executedPlan
    val exchanges = collect(plan) { case exchange: ColumnarShuffleExchangeExec => exchange }
    assert(exchanges.nonEmpty, plan.toString)
    exchanges.foreach {
      exchange => assert(exchange.metrics("useCellShuffle").value > 0, plan.toString)
    }
  }

  test("ordinary serializer reads forced Cell hash and single exchanges with nested adapter") {
    withSQLConf(
      BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key -> "4",
      BoltConfig.CELL_NATIVE_NESTED_TYPES.key -> "false",
      BoltConfig.GLUTEN_SHUFFLE_INSIDE_BOLT.key -> "false") {
      val input = nestedInput()
      checkCellResult(input.repartition(4, col("k")), inputRows)
      checkCellResult(input.repartition(1), inputRows)
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(s"native aggregate reads preferred Cell range exchange with AQE=$adaptive") {
      val expected = expectedAggregate()
      withSQLConf(
        BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key -> "1",
        BoltConfig.PREFER_CELL_SHUFFLE.key -> "true",
        BoltConfig.GLUTEN_SHUFFLE_INSIDE_BOLT.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString
      ) {
        val grouped = aggregate(nestedInput().repartitionByRange(4, col("k")))
        checkCellResult(grouped, expected)
        val plan = grouped.queryExecution.executedPlan
        assert(
          collect(plan) { case agg: HashAggregateExecTransformer => agg }.nonEmpty,
          plan.toString)
      }
    }
  }

  // With four and then two partitions, these widths cover equality and crossing of each threshold.
  for (numColumns <- Seq(40, 41, 80, 81)) {
    test(s"consecutive round-robin Cell shuffles with $numColumns columns") {
      withSQLConf(
        BoltConfig.PREFER_CELL_SHUFFLE.key -> "true",
        BoltConfig.GLUTEN_SHUFFLE_INSIDE_BOLT.key -> "false",
        BoltConfig.BOLT_ROW_BASED_SHUFFLE_THRESHOLD.key -> "160",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.CollapseRepartition"
      ) {
        val schema =
          StructType((0 until numColumns).map(i => StructField(s"c$i", LongType, nullable = false)))
        val expected = (0L until 32L).map {
          id => Row.fromSeq((0 until numColumns).map(i => id * numColumns + i))
        }
        val shuffled = spark
          .createDataFrame(spark.sparkContext.parallelize(expected, 2), schema)
          .filter(col("c0") >= 0)
          .repartition(4)
          .repartition(2)

        val plan = shuffled.queryExecution.executedPlan
        val exchanges = collect(plan) { case exchange: ColumnarShuffleExchangeExec => exchange }
        assert(exchanges.size == 2, plan.toString)
        assert(
          exchanges.map(_.outputPartitioning).toSet ==
            Set(RoundRobinPartitioning(2), RoundRobinPartitioning(4)),
          plan.toString)

        // The outer writer must read the inner Cell shuffle through the ordinary serializer.
        checkAnswer(shuffled, expected)
        exchanges.foreach {
          exchange => assert(exchange.metrics("useCellShuffle").value > 0, plan.toString)
        }
      }
    }
  }

  test(
    "Cell MapStatus applies configurable compression floor while preserving empty and non-Cell") {
    val written = Array(0L, 100L, 500L, 10L, 5L)
    val raw = Array(0L, 900L, 900L, 31L, 0L)

    // Non-Cell shuffle returns partitionLengths unchanged.
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .mapStatusPartitionLengths(written, raw, useCellShuffle = false, floorDivisor = 3L)
        .sameElements(written))

    // Floor divisor <= 0 disables clamping.
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .mapStatusPartitionLengths(written, raw, useCellShuffle = true, floorDivisor = 0L)
        .sameElements(written))

    // Cell shuffle clamps non-empty partitions to at least ceil(raw / k) while keeping 0 as 0.
    val cellSizes = org.apache.spark.shuffle.ColumnarShuffleWriter
      .mapStatusPartitionLengths(written, raw, useCellShuffle = true, floorDivisor = 3L)
    assert(cellSizes.sameElements(Array(0L, 300L, 500L, 11L, 5L)))

    // Mismatched or missing arrays fall back safely to partitionLengths.
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .mapStatusPartitionLengths(
          written,
          Array.emptyLongArray,
          useCellShuffle = true,
          floorDivisor = 3L)
        .sameElements(written))
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .mapStatusPartitionLengths(written, null, useCellShuffle = true, floorDivisor = 3L)
        .sameElements(written))
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .mapStatusPartitionLengths(null, raw, useCellShuffle = true, floorDivisor = 3L) == null)

    val result = org.apache.gluten.proto.ShuffleWriterResult
      .newBuilder()
      .addRawPartitionLengths(10L)
      .addRawPartitionLengths(20L)
      .build()
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .extractRawPartitionLengths(result, useCellShuffle = false, floorDivisor = 3L) == null)
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .extractRawPartitionLengths(result, useCellShuffle = true, floorDivisor = 0L) == null)
    assert(
      org.apache.spark.shuffle.ColumnarShuffleWriter
        .extractRawPartitionLengths(result, useCellShuffle = true, floorDivisor = 3L)
        .sameElements(Array(10L, 20L)))
  }

  for (insideBolt <- Seq(true, false)) {
    test(s"Cell shuffle reports logical uncompressed dataSize (shuffleInsideBolt=$insideBolt)") {
      withSQLConf(
        BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key -> "4",
        BoltConfig.GLUTEN_SHUFFLE_INSIDE_BOLT.key -> insideBolt.toString) {
        val df = spark
          .range(0, 20000, 1, 2)
          .selectExpr(
            "id % 7 AS c1",
            "100000L + (id % 64) AS c2",
            "(id % 2) + 1L AS c3",
            "id % 256 AS c4")
          .repartition(4, col("c1"))
        df.collect()
        val exchanges = collect(df.queryExecution.executedPlan) {
          case e: ColumnarShuffleExchangeExec => e
        }
        assert(exchanges.size == 1)
        val exchange = exchanges.head
        assert(exchange.metrics("useCellShuffle").value > 0)
        // 20,000 rows * 4 BIGINT columns * (8B value + unconditional 1-bit validity) across
        // 2 map tasks * 4 partitions (at most 1 rounding byte per column per partition payload).
        val minExpected = 20000L * 32L + 4L * ((20000L + 7L) / 8L)
        val maxExpected = minExpected + 4L * 2L * 4L
        val dataSize = exchange.metrics("dataSize").value
        assert(dataSize >= minExpected && dataSize <= maxExpected, s"dataSize=$dataSize")
      }
    }
  }

  for (insideBolt <- Seq(true, false)) {
    test(s"Cell MapStatus floor prevents AQE over-coalescing (shuffleInsideBolt=$insideBolt)") {
      def runJoin(floorDivisor: Long): (Long, Int) = {
        var maxDataSize = 0L
        var maxCoalesced = 0
        withSQLConf(
          BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key -> "4",
          BoltConfig.GLUTEN_SHUFFLE_INSIDE_BOLT.key -> insideBolt.toString,
          BoltConfig.CELL_MAP_STATUS_COMPRESSION_FLOOR_DIVISOR.key -> floorDivisor.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST.key -> "false",
          SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key -> "1",
          SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "262144",
          SQLConf.SHUFFLE_PARTITIONS.key -> "16",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1"
        ) {
          val left = spark
            .range(0, 100000, 1, 4)
            .selectExpr(
              "id % 100 AS k",
              "100000L + (id % 64) AS c2",
              "(id % 2) + 1L AS c3",
              "id % 16 AS c4")
          val right = spark
            .range(0, 100, 1, 2)
            .selectExpr("id AS k", "id + 1L AS r1")
          val joined = left
            .join(right, Seq("k"))
            .agg(
              count("*"),
              sum(col("c2") + col("r1")),
              sum(col("c3") + col("r1")),
              sum(col("c4") + col("r1")))
          val rows = joined.collect()
          assert(rows.length == 1 && rows.head.getLong(0) == 100000L)

          val plan = joined.queryExecution.executedPlan
          val exchanges = collect(plan) { case e: ColumnarShuffleExchangeExec => e }
          assert(exchanges.nonEmpty, plan.toString)
          assert(exchanges.forall(_.metrics("useCellShuffle").value > 0), plan.toString)
          maxDataSize = exchanges.map(_.metrics("dataSize").value).max

          val shuffleReads = collect(plan) {
            case r: org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec => r
          }
          assert(shuffleReads.nonEmpty, plan.toString)
          maxCoalesced = shuffleReads.map(_.partitionSpecs.size).max
        }
        (maxDataSize, maxCoalesced)
      }

      // 100,000 rows * 4 BIGINT columns * (8B value + unconditional 1-bit validity) across
      // 4 map tasks * 16 partitions.
      val minExpected = 100000L * 32L + 4L * ((100000L + 7L) / 8L)
      val maxExpected = minExpected + 4L * 4L * 16L

      // Default floor divisor (3): keeps >= 4 coalesced partitions instead of over-coalescing.
      val (defaultDataSize, defaultPartitions) = runJoin(3L)
      assert(defaultDataSize >= minExpected && defaultDataSize <= maxExpected)
      assert(defaultPartitions >= 4)

      // Disabled floor (0): compressed Cell bytes allow AQE to coalesce to fewer partitions.
      val (disabledDataSize, disabledPartitions) = runJoin(0L)
      assert(disabledDataSize >= minExpected && disabledDataSize <= maxExpected)
      assert(disabledPartitions < defaultPartitions)
    }
  }
}
