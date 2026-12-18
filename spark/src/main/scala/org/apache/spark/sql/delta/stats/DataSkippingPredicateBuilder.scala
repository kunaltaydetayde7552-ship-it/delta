/*
 * Copyright (2021) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta.stats

import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.stats.DeltaStatistics.{MAX, MIN}

import org.apache.spark.sql.Column
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType}

/**
 * A trait that defines interfaces for a data skipping predicate builder.
 *
 * Note that 'IsNull', 'IsNotNull' and 'StartsWith' are handled at a column (not expression) level
 * within [[DataFiltersBuilder.constructDataFilters]].
 *
 * Note that the 'value' passed in for each of the interface should be [[SkippingEligibleLiteral]].
 */
private [sql] trait DataSkippingPredicateBuilder {
  /** The predicate should match any file which contains the requested point. */
  def equalTo(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]

  /** The predicate should match any file which contains anything other than the rejected point. */
  def notEqualTo(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]

  /**
   * The predicate should match any file which contains values less than the requested upper bound.
   */
  def lessThan(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]

  /**
   * The predicate should match any file which contains values less than or equal to the requested
   * upper bound.
   */
  def lessThanOrEqual(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]

  /**
   * The predicate should match any file which contains values larger than the requested lower
   * bound.
   */
  def greaterThan(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]

  /**
   * The predicate should match any file which contains values larger than or equal to the requested
   * lower bound.
   */
  def greaterThanOrEqual(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate]
}

/**
 * A collection of supported data skipping predicate builders.
 */
object DataSkippingPredicateBuilder {
  /** Predicate builder for skipping eligible columns. */
  case object ColumnBuilder extends ColumnPredicateBuilder
}

/**
 * Predicate builder for skipping eligible columns.
 */
private [stats] class ColumnPredicateBuilder extends DataSkippingPredicateBuilder {
  /**
   * Parquet does not write NaN values to min/max statistics. A file can therefore have finite
   * bounds even when it contains NaN values. Spark SQL orders NaN above all finite values and
   * treats NaN as equal to itself, so predicates whose result may be TRUE for NaN cannot use the
   * finite bounds to prove that a file is irrelevant.
   */
  private def isFloatingPoint(dataType: DataType): Boolean =
    dataType == FloatType || dataType == DoubleType

  private def isNaNLiteral(value: Column): Boolean = value.expr match {
    case Literal(v: java.lang.Double, _) => v.isNaN
    case Literal(v: java.lang.Float, _) => v.isNaN
    case _ => false
  }

  def equalTo(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] = {
    // NaN = NaN under Spark SQL semantics, but NaN is absent from Parquet min/max stats.
    if (isFloatingPoint(value.expr.dataType) && isNaNLiteral(value)) return None
    statsProvider.getPredicateWithStatTypesIfExists(colPath, value.expr.dataType, MIN, MAX) {
      (min, max) => min <= value && value <= max
    }
  }

  def notEqualTo(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] = {
    // NaN != any finite value, so a file with NaN may match regardless of its finite bounds.
    if (isFloatingPoint(value.expr.dataType)) return None
    statsProvider.getPredicateWithStatTypesIfExists(colPath, value.expr.dataType, MIN, MAX) {
      (min, max) => min < value || value < max
    }
  }

  def lessThan(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] =
    statsProvider.getPredicateWithStatTypeIfExists(colPath, value.expr.dataType, MIN)(_ < value)

  def lessThanOrEqual(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] =
    statsProvider.getPredicateWithStatTypeIfExists(colPath, value.expr.dataType, MIN)(_ <= value)

  def greaterThan(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] =
    if (isFloatingPoint(value.expr.dataType)) None
    else statsProvider.getPredicateWithStatTypeIfExists(
      colPath, value.expr.dataType, MAX)(_ > value)

  def greaterThanOrEqual(statsProvider: StatsProvider, colPath: Seq[String], value: Column)
    : Option[DataSkippingPredicate] =
    if (isFloatingPoint(value.expr.dataType)) None
    else statsProvider.getPredicateWithStatTypeIfExists(
      colPath, value.expr.dataType, MAX)(_ >= value)
}

