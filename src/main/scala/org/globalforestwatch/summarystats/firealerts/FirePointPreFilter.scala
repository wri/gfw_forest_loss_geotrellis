package org.globalforestwatch.summarystats.firealerts

import cats.data.NonEmptyList
import geotrellis.vector
import org.apache.log4j.Logger
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SparkSession}
import org.globalforestwatch.features.{FeatureFilter, FeatureId, SpatialFeatureDF}
import org.locationtech.jts.geom.{Envelope, Geometry}

/**
  * Drops fire points that cannot fall inside any of the analysis features,
  * before the (expensive) raster lookup of FireAlertsRDD runs on every point.
  *
  * The features' envelopes, padded by a small margin, are rasterized onto a
  * coarse grid of cells, and only fire points in one of those cells are kept.
  * This is a conservative filter: every point that the exact point-in-polygon
  * join in FireAlertsAnalysis.joinWithFeatures would match is kept (including
  * points on a feature's boundary), so the final output is unchanged. The
  * filter only removes work.
  *
  * It helps when the features cover a small part of the world, e.g. the daily
  * RW areas run over newly created user areas against the full fire archive.
  * See isUseful for when it is applied at all. Even then, if the features
  * cover a large number of cells, the filter is skipped.
  */
object FirePointPreFilter {
  val logger: Logger = Logger.getLogger("FirePointPreFilter")

  /** Feature types whose features can be small enough for the filter to help.
    * GADM and WDPA features cover most of the world's land, so the filter
    * would never remove much there, and isn't worth the extra read of the
    * feature file. */
  val FilteredFeatureTypes: Set[String] = Set("geostore")

  /** Whether the filter is worth applying. Change-only runs read only one day
    * of fires, so there is little to gain there. */
  def isUseful(featureType: String, changeOnly: Boolean): Boolean =
    !changeOnly && FilteredFeatureTypes.contains(featureType)

  /** Cell size of the filter grid, in degrees. */
  val CellSize: Double = 0.1

  /** Margin added around each feature envelope, in degrees. Much larger than
    * the 1e-10 rounding of fire coordinates in the later join, so points on or
    * very near a feature's boundary are never dropped. */
  val EnvelopeMargin: Double = 1e-6

  /** Skip the filter if the features cover more cells than this (about 15%
    * of the 0.1 degree grid of the whole world). */
  val MaxCells: Long = 1000000L

  private val NumRows: Long = math.round(180 / CellSize) + 2

  private def cellIndex(coord: Double): Long =
    math.floor(coord / CellSize).toLong

  /** Id of the cell that contains the point (x, y). */
  def cellId(x: Double, y: Double): Long =
    (cellIndex(x) + math.round(180 / CellSize) + 1) * NumRows +
      (cellIndex(y) + math.round(90 / CellSize) + 1)

  /** Ids of all cells that intersect the padded envelope. */
  def cellIds(envelope: Envelope): Iterator[Long] = {
    val e = new Envelope(envelope)
    e.expandBy(EnvelopeMargin)
    for {
      ix <- (cellIndex(e.getMinX) to cellIndex(e.getMaxX)).iterator
      iy <- (cellIndex(e.getMinY) to cellIndex(e.getMaxY)).iterator
    } yield {
      (ix + math.round(180 / CellSize) + 1) * NumRows +
        (iy + math.round(90 / CellSize) + 1)
    }
  }

  /** Number of cells that the padded envelope intersects. */
  def cellCount(envelope: Envelope): Long = {
    val e = new Envelope(envelope)
    e.expandBy(EnvelopeMargin)
    (cellIndex(e.getMaxX) - cellIndex(e.getMinX) + 1) *
      (cellIndex(e.getMaxY) - cellIndex(e.getMinY) + 1)
  }

  /** Keep only the fire points whose cell is in cells. */
  def filterPoints(
    fireRDD: RDD[vector.Feature[vector.Geometry, FeatureId]],
    cells: Set[Long]
  ): RDD[vector.Feature[vector.Geometry, FeatureId]] = {
    val cellsBc = fireRDD.sparkContext.broadcast(cells)
    fireRDD.filter { feature =>
      val env = feature.geom.getEnvelopeInternal
      cellsBc.value.contains(cellId(env.getMinX, env.getMinY))
    }
  }

  def apply(
    fireRDD: RDD[vector.Feature[vector.Geometry, FeatureId]],
    featureUris: NonEmptyList[String],
    featureType: String,
    featureFilter: FeatureFilter,
    spark: SparkSession
  ): RDD[vector.Feature[vector.Geometry, FeatureId]] = {
    // Read the features the same way joinWithFeatures does, so the filter is
    // computed over exactly the geometries that the final join uses.
    val envelopes: RDD[Envelope] =
      SpatialFeatureDF(featureUris, featureType, featureFilter, "geom", spark)
        .select("polyshape")
        .rdd
        .map { row: Row => row.getAs[Geometry](0).getEnvelopeInternal }
        .filter(e => !e.isNull)
        .cache()

    val maxPossibleCells = envelopes.map(cellCount).fold(0L)(_ + _)
    if (maxPossibleCells > MaxCells) {
      logger.info(
        s"Features cover up to $maxPossibleCells cells (> $MaxCells), so not pre-filtering fire points"
      )
      envelopes.unpersist()
      return fireRDD
    }

    val cells: Set[Long] = envelopes.flatMap(cellIds).distinct().collect().toSet
    envelopes.unpersist()
    logger.info(s"Pre-filtering fire points to ${cells.size} cells of $CellSize degrees")

    filterPoints(fireRDD, cells)
  }
}
