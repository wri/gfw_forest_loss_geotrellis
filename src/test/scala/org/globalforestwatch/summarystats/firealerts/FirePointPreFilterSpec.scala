package org.globalforestwatch.summarystats.firealerts

import java.nio.charset.StandardCharsets
import java.nio.file.Files

import cats.data.NonEmptyList
import geotrellis.vector
import org.globalforestwatch.{DefaultTag, TestEnvironment}
import org.globalforestwatch.features.{FeatureFilter, FeatureId, FireAlertViirsFeatureId}
import org.locationtech.jts.geom.{Coordinate, Envelope, GeometryFactory}
import org.locationtech.jts.io.WKBWriter

import scala.util.Random

class FirePointPreFilterSpec extends TestEnvironment {
  private val gf = new GeometryFactory()

  private def fire(lon: Double, lat: Double): vector.Feature[vector.Geometry, FeatureId] =
    vector.Feature(
      gf.createPoint(new Coordinate(lon, lat)),
      FireAlertViirsFeatureId(lon, lat, "2026-12-01", 1200, "n", 300.0, 290.0, 1.0)
    )

  private def box(minX: Double, minY: Double, maxX: Double, maxY: Double) =
    gf.toGeometry(new Envelope(minX, maxX, minY, maxY))

  /** Write a geostore features TSV (geostore_id, geom as hex WKB, tcl, glad). */
  private def geostoreTsv(geoms: Seq[org.locationtech.jts.geom.Geometry]): String = {
    val writer = new WKBWriter(2, true)
    val rows = geoms.zipWithIndex.map { case (g, i) =>
      g.setSRID(4326)
      s"geostore-$i\t${WKBWriter.toHex(writer.write(g))}\tfalse\tfalse"
    }
    val path = scratchDir.resolve(s"geostore-${Random.nextInt(1000000)}.tsv")
    Files.write(path, ("geostore_id\tgeom\ttcl\tglad" +: rows).mkString("\n").getBytes(StandardCharsets.UTF_8))
    path.toUri.toString
  }

  describe("isUseful") {
    it("applies only to full runs over geostore features", DefaultTag) {
      FirePointPreFilter.isUseful("geostore", changeOnly = false) shouldBe true
      FirePointPreFilter.isUseful("geostore", changeOnly = true) shouldBe false
      forAll(Seq("gadm", "wdpa", "feature")) { featureType =>
        FirePointPreFilter.isUseful(featureType, changeOnly = false) shouldBe false
        FirePointPreFilter.isUseful(featureType, changeOnly = true) shouldBe false
      }
    }
  }

  describe("cellIds") {
    it("covers every point inside or on the boundary of the envelope", DefaultTag) {
      val rnd = new Random(42)
      val envelopes = Seq(
        new Envelope(10.0, 10.3, -2.2, -1.9),       // edges exactly on cell lines
        new Envelope(-0.05, 0.05, -0.05, 0.05),     // straddles the origin
        new Envelope(179.95, 180.0, 89.95, 90.0),   // world corner
        new Envelope(-180.0, -179.95, -90.0, -89.95),
        new Envelope(12.34567, 12.34567, 1.5, 1.5)  // a single point
      ) ++ Seq.fill(50) {
        val x = rnd.nextDouble() * 350 - 175
        val y = rnd.nextDouble() * 170 - 85
        new Envelope(x, x + rnd.nextDouble() * 3, y, y + rnd.nextDouble() * 3)
      }
      forAll(envelopes) { env =>
        val cells = FirePointPreFilter.cellIds(env).toSet
        FirePointPreFilter.cellCount(env) shouldBe cells.size.toLong
        val corners = Seq(
          (env.getMinX, env.getMinY), (env.getMinX, env.getMaxY),
          (env.getMaxX, env.getMinY), (env.getMaxX, env.getMaxY)
        )
        val inside = Seq.fill(200) {
          (env.getMinX + rnd.nextDouble() * env.getWidth, env.getMinY + rnd.nextDouble() * env.getHeight)
        }
        forAll(corners ++ inside) { case (x, y) =>
          cells should contain(FirePointPreFilter.cellId(x, y))
        }
      }
    }
  }

  describe("apply") {
    it("keeps points in or on the features and drops points far away", DefaultTag) {
      val features = geostoreTsv(Seq(box(10.0, -2.2, 10.3, -1.9), box(-60.123, -3.456, -60.0, -3.4)))
      val inside = Seq(fire(10.1, -2.0), fire(-60.05, -3.42))
      val onBoundary = Seq(fire(10.0, -2.2), fire(10.3, -1.9), fire(-60.123, -3.43), fire(-60.0, -3.4))
      val farAway = Seq(fire(20.0, 5.0), fire(-60.0, -10.0), fire(100.0, 40.0), fire(10.5, -2.0))
      val fireRDD = spark.sparkContext.parallelize(inside ++ onBoundary ++ farAway, 4)

      val kept = FirePointPreFilter(
        fireRDD, NonEmptyList.one(features), "geostore", FeatureFilter.empty, spark
      ).collect().map(_.data).toSet

      kept should contain allElementsOf (inside ++ onBoundary).map(_.data)
      kept should contain noElementsOf farAway.map(_.data)
    }

    it("does not filter when the features cover too many cells", DefaultTag) {
      val features = geostoreTsv(Seq(box(-170.0, -80.0, 170.0, 80.0)))
      val points = Seq(fire(1.0, 1.0), fire(-179.9, 89.9))
      val fireRDD = spark.sparkContext.parallelize(points, 2)

      val result = FirePointPreFilter(
        fireRDD, NonEmptyList.one(features), "geostore", FeatureFilter.empty, spark
      )

      result shouldBe theSameInstanceAs(fireRDD)
    }
  }
}
