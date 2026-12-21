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

import org.apache.gluten.config.BoltConfig

import org.apache.spark.{MapOutputStatistics, ShuffleDependency, SimpleFutureAction}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleWriteMetricsReporter}

import scala.concurrent.Future

object BoltMapOutputStatistics {

  /**
   * Submits a shuffle map stage via Spark's native SimpleFutureAction so AQE observes
   * compression-calibrated MapOutputStatistics without mutating physical MapStatus or wrapping
   * FutureAction.
   */
  def submitMapStage[T](
      dependency: ShuffleDependency[_, _, _],
      metrics: Map[String, SQLMetric],
      defaultSubmit: => Future[T]): Future[T] = {
    val conf = BoltConfig.get
    val targetCompressionRatio = conf.columnarShuffleAqeTargetCompressionRatio
    val maxScaleFactor = conf.columnarShuffleAqeMaxScaleFactor
    if (targetCompressionRatio <= 0.0 || maxScaleFactor <= 1.0) {
      return defaultSubmit
    }
    val sc = dependency.rdd.sparkContext
    sc.assertNotStopped()
    val callSite = sc.getCallSite()
    var result: MapOutputStatistics = null
    val waiter = sc.dagScheduler.submitMapStage(
      dependency,
      (r: MapOutputStatistics) => {
        result = adjust(r, metrics, targetCompressionRatio, maxScaleFactor)
      },
      callSite,
      sc.localProperties.get)
    new SimpleFutureAction[MapOutputStatistics](waiter, result).asInstanceOf[Future[T]]
  }

  private[execution] def adjust(
      stats: MapOutputStatistics,
      metrics: Map[String, SQLMetric],
      targetCompressionRatio: Double,
      maxScaleFactor: Double): MapOutputStatistics = {
    if (stats == null || stats.bytesByPartitionId == null) {
      return stats
    }
    val scaled = scale(stats.bytesByPartitionId, metrics, targetCompressionRatio, maxScaleFactor)
    if (scaled eq stats.bytesByPartitionId) {
      stats
    } else {
      new MapOutputStatistics(stats.shuffleId, scaled)
    }
  }

  /**
   * Scales AQE MapOutputStatistics partition sizes when a Bolt shuffle stage achieves a higher
   * effective compression ratio than Spark AQE assumes, preventing over-coalescing without mutating
   * physical MapStatus or underlying shuffle I/O metrics.
   *
   * Returns `bytesByPartitionId` unchanged when no scaling applies; otherwise allocates a new array
   * while strictly preserving 0L entries.
   */
  private[execution] def scale(
      bytesByPartitionId: Array[Long],
      metrics: Map[String, SQLMetric],
      targetCompressionRatio: Double,
      maxScaleFactor: Double): Array[Long] = {
    val dataSize = metrics.get("dataSize").map(_.value).getOrElse(0L)
    if (targetCompressionRatio <= 0.0 || maxScaleFactor <= 1.0 || dataSize <= 0L) {
      return bytesByPartitionId
    }
    val compressedSum = bytesByPartitionId.foldLeft(0L) {
      (acc, b) => if (b <= 0L) acc else if (Long.MaxValue - acc < b) Long.MaxValue else acc + b
    }
    if (compressedSum <= 0L) {
      return bytesByPartitionId
    }
    // Use the larger of deduplicated MapOutputStatistics bytes and cumulative shuffle bytes
    // written so partial stage retries do not inflate the ratio via double-counted dataSize.
    val bytesWritten =
      metrics.get(SQLShuffleWriteMetricsReporter.SHUFFLE_BYTES_WRITTEN).map(_.value).getOrElse(0L)
    val ratio = dataSize.toDouble / math.max(compressedSum, bytesWritten).toDouble
    if (ratio <= targetCompressionRatio) {
      return bytesByPartitionId
    }
    val factor = math.min(ratio / targetCompressionRatio, maxScaleFactor)
    bytesByPartitionId.map {
      case b if b <= 0L => b
      case b =>
        val scaled = b.toDouble * factor
        if (scaled >= Long.MaxValue.toDouble) Long.MaxValue else math.max(1L, math.round(scaled))
    }
  }
}
