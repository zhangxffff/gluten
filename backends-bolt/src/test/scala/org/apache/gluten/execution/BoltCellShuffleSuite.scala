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
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec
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

  private val numCoalesceInputPartitions: Int = 10

  private def checkCoalescedCellShuffle(
      advisoryPartitionSizeInBytes: Int,
      minNumPostShufflePartitions: Option[Int],
      expectedCoalescedReads: Int,
      expectedPostShufflePartitions: Int)(buildQuery: => (DataFrame, DataFrame)): Unit = {
    withSQLConf(
      SQLConf.SHUFFLE_PARTITIONS.key -> "5",
      SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "5",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.FETCH_SHUFFLE_BLOCKS_IN_BATCH.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> advisoryPartitionSizeInBytes.toString,
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key ->
        minNumPostShufflePartitions.getOrElse(1).toString
    ) {
      val (df, expected) = buildQuery
      checkCellResult(df, expected.collect().toSeq)
      val finalPlan = stripAQEPlan(df.queryExecution.executedPlan)
      val shuffleReads = finalPlan.collect {
        case r: AQEShuffleReadExec if r.hasCoalescedPartition => r
      }
      minNumPostShufflePartitions match {
        case Some(_) =>
          assert(shuffleReads.isEmpty, finalPlan.toString)
        case None =>
          assert(shuffleReads.length == expectedCoalescedReads, finalPlan.toString)
          shuffleReads.foreach {
            read =>
              assert(
                read.outputPartitioning.numPartitions == expectedPostShufflePartitions,
                finalPlan.toString)
          }
      }
    }
  }

  Seq(Some(5), None).foreach {
    minNumPostShufflePartitions =>
      val testNameNote = minNumPostShufflePartitions match {
        case Some(numPartitions) => s" (minNumPostShufflePartitions: $numPartitions)"
        case None => ""
      }

      test(s"AQE coalescing reducers with Cell shuffle: aggregate operator$testNameNote") {
        // Cell shuffle partition sizes are ~600 B each (5 partitions); advisory 1500 B merges into
        // 3 partitions ([0,1], [2,3], [4]).
        checkCoalescedCellShuffle(
          advisoryPartitionSizeInBytes = 1500,
          minNumPostShufflePartitions = minNumPostShufflePartitions,
          expectedCoalescedReads = 1,
          expectedPostShufflePartitions = 3
        ) {
          val df = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 20 as key", "id as value")
            .groupBy("key")
            .count()
          val expected = spark.range(0, 20).selectExpr("id", "50 as cnt")
          (df, expected)
        }
      }

      test(s"AQE coalescing reducers with Cell shuffle: join operator$testNameNote") {
        // Combined Cell shuffle partition sizes are ~1730-1940 B each; advisory 6000 B merges into
        // 2 partitions ([0,1,2], [3,4]).
        checkCoalescedCellShuffle(
          advisoryPartitionSizeInBytes = 6000,
          minNumPostShufflePartitions = minNumPostShufflePartitions,
          expectedCoalescedReads = 2,
          expectedPostShufflePartitions = 2
        ) {
          val df1 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key1", "id as value1")
          val df2 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key2", "id as value2")
          val join = df1.join(df2, col("key1") === col("key2")).select(col("key1"), col("value2"))
          val expected = spark
            .range(0, 1000)
            .selectExpr("id % 500 as key", "id as value")
            .union(spark.range(0, 1000).selectExpr("id % 500 as key", "id as value"))
          (join, expected)
        }
      }

      test(s"AQE coalescing reducers with Cell shuffle: complex query 1$testNameNote") {
        // Combined Cell shuffle partition sizes are ~1515-1650 B each; advisory 5500 B merges into
        // 2 partitions ([0,1,2], [3,4]).
        checkCoalescedCellShuffle(
          advisoryPartitionSizeInBytes = 5500,
          minNumPostShufflePartitions = minNumPostShufflePartitions,
          expectedCoalescedReads = 2,
          expectedPostShufflePartitions = 2
        ) {
          val df1 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key1", "id as value1")
            .groupBy("key1")
            .count()
            .toDF("key1", "cnt1")
          val df2 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key2", "id as value2")
            .groupBy("key2")
            .count()
            .toDF("key2", "cnt2")
          val join = df1.join(df2, col("key1") === col("key2")).select(col("key1"), col("cnt2"))
          val expected = spark.range(0, 500).selectExpr("id", "2 as cnt")
          (join, expected)
        }
      }

      test(s"AQE coalescing reducers with Cell shuffle: complex query 2$testNameNote") {
        // Combined Cell shuffle partition sizes are ~1880-2085 B each; advisory 4500 B merges into
        // 3 partitions ([0,1], [2,3], [4]).
        checkCoalescedCellShuffle(
          advisoryPartitionSizeInBytes = 4500,
          minNumPostShufflePartitions = minNumPostShufflePartitions,
          expectedCoalescedReads = 2,
          expectedPostShufflePartitions = 3
        ) {
          val df1 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key1", "id as value1")
            .groupBy("key1")
            .count()
            .toDF("key1", "cnt1")
          val df2 = spark
            .range(0, 1000, 1, numCoalesceInputPartitions)
            .selectExpr("id % 500 as key2", "id as value2")
          val join = df1
            .join(df2, col("key1") === col("key2"))
            .select(col("key1"), col("cnt1"), col("value2"))
          val expected = spark
            .range(0, 1000)
            .selectExpr("id % 500 as key", "2 as cnt", "id as value")
          (join, expected)
        }
      }
  }
}
