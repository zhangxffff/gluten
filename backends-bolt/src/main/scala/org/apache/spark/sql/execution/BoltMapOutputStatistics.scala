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

import org.apache.spark.{FutureAction, MapOutputStatistics}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleWriteMetricsReporter}

import scala.concurrent.{CanAwait, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.Try

object BoltMapOutputStatistics {
  private val sameThreadExecutionContext: ExecutionContext =
    ExecutionContext.fromExecutor((command: Runnable) => command.run())

  final private[execution] class MappedFutureAction[T, U](underlying: FutureAction[T], f: T => U)
    extends FutureAction[U] {
    private val mapped: Future[U] = underlying.map(f)(sameThreadExecutionContext)

    override def cancel(): Unit = underlying.cancel()

    // Required by Spark 4.0+ FutureAction; omit `override` for Spark 3.x compatibility.
    def cancel(reason: Option[String]): Unit = underlying.cancel()

    override def isCancelled: Boolean = underlying.isCancelled

    override def jobIds: Seq[Int] = underlying.jobIds

    override def isCompleted: Boolean = mapped.isCompleted

    override def value: Option[Try[U]] = mapped.value

    override def onComplete[R](func: Try[U] => R)(implicit executor: ExecutionContext): Unit =
      mapped.onComplete(func)

    override def ready(atMost: Duration)(implicit permit: CanAwait): this.type = {
      mapped.ready(atMost)
      this
    }

    override def result(atMost: Duration)(implicit permit: CanAwait): U =
      mapped.result(atMost)

    override def transform[S](fn: Try[U] => Try[S])(implicit
        executor: ExecutionContext): Future[S] =
      mapped.transform(fn)

    override def transformWith[S](
        fn: Try[U] => Future[S])(implicit executor: ExecutionContext): Future[S] =
      mapped.transformWith(fn)
  }

  /**
   * Wraps the shuffle map stage future so Spark AQE observes compression-calibrated
   * MapOutputStatistics without mutating physical MapStatus or losing FutureAction cancellation.
   */
  def postProcess[T](future: Future[T], metrics: Map[String, SQLMetric]): Future[T] = {
    val conf = BoltConfig.get
    val targetCompressionRatio = conf.columnarShuffleAqeTargetCompressionRatio
    val maxScaleFactor = conf.columnarShuffleAqeMaxScaleFactor
    if (targetCompressionRatio <= 0.0 || maxScaleFactor <= 1.0) {
      return future
    }
    future match {
      case action: FutureAction[_] =>
        new MappedFutureAction[T, T](
          action.asInstanceOf[FutureAction[T]],
          {
            case stats: MapOutputStatistics if stats.bytesByPartitionId != null =>
              val adjusted =
                scale(stats.bytesByPartitionId, metrics, targetCompressionRatio, maxScaleFactor)
              if (adjusted eq stats.bytesByPartitionId) {
                stats.asInstanceOf[T]
              } else {
                new MapOutputStatistics(stats.shuffleId, adjusted).asInstanceOf[T]
              }
            case other => other
          }
        )
      case other => other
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
    if (targetCompressionRatio <= 0.0 || maxScaleFactor <= 1.0 || bytesByPartitionId.isEmpty) {
      return bytesByPartitionId
    }
    val dataSize = metrics.get("dataSize").map(_.value).getOrElse(0L)
    if (dataSize <= 0L) {
      return bytesByPartitionId
    }
    var compressedSum = 0L
    var i = 0
    while (i < bytesByPartitionId.length) {
      val bytes = bytesByPartitionId(i)
      if (bytes > 0L) {
        compressedSum =
          if (Long.MaxValue - compressedSum < bytes) Long.MaxValue else compressedSum + bytes
      }
      i += 1
    }
    if (compressedSum <= 0L) {
      return bytesByPartitionId
    }
    // Use the larger of deduplicated MapOutputStatistics bytes and cumulative shuffle bytes
    // written so partial stage retries do not inflate the ratio via double-counted dataSize.
    val bytesWritten =
      metrics.get(SQLShuffleWriteMetricsReporter.SHUFFLE_BYTES_WRITTEN).map(_.value).getOrElse(0L)
    val effectiveCompressedBytes = math.max(compressedSum, bytesWritten)
    val ratio = dataSize.toDouble / effectiveCompressedBytes.toDouble
    if (ratio <= targetCompressionRatio) {
      return bytesByPartitionId
    }
    val scaleFactor = math.min(ratio / targetCompressionRatio, maxScaleFactor)
    if (scaleFactor <= 1.0) {
      return bytesByPartitionId
    }
    val scaled = new Array[Long](bytesByPartitionId.length)
    i = 0
    while (i < bytesByPartitionId.length) {
      val bytes = bytesByPartitionId(i)
      scaled(i) = if (bytes <= 0L) {
        bytes
      } else {
        val scaledDouble = bytes.toDouble * scaleFactor
        if (scaledDouble >= Long.MaxValue.toDouble) {
          Long.MaxValue
        } else {
          math.max(1L, math.round(scaledDouble))
        }
      }
      i += 1
    }
    scaled
  }
}
