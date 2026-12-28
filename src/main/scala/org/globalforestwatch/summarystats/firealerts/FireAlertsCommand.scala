package org.globalforestwatch.summarystats.firealerts

import org.globalforestwatch.summarystats.SummaryCommand
import cats.implicits._
import com.monovore.decline.Opts
import org.globalforestwatch.features._
import org.globalforestwatch.config.GfwConfig

object FireAlertsCommand extends SummaryCommand {
  val changeOnlyOpt: Opts[Boolean] =
    Opts.flag("change_only", "Process change only").orFalse

  val fireAlertsCommand: Opts[Unit] = Opts.subcommand(
    name = FireAlertsAnalysis.name,
    help = "Compute summary fire alert statistics for GFW dashboards."
  ) {
    (
      defaultOptions,
      changeOnlyOpt,
      requiredFireAlertOptions,
      featureFilterOptions
    ).mapN { (default, changeOnly, fireAlert, filterOptions) =>
      val kwargs = Map(
        "featureUris" -> default.featureUris,
        "outputUrl" -> default.outputUrl,
        "splitFeatures" -> default.splitFeatures,
        "noOutputPathSuffix" -> default.noOutputPathSuffix,
        "changeOnly" -> changeOnly,
        "fireAlertType" -> fireAlert.alertType,
        "config" -> GfwConfig.get()
      )

      val featureFilter = FeatureFilter.fromOptions(default.featureType, filterOptions)
      val firesFeatureFilter = FeatureFilter.fromOptions(fireAlert.alertType, filterOptions)

      runAnalysis { spark =>
        val featureRDD = fireAlert.alertType match {
          case "viirs" | "modis" =>
            val fireRDD = FeatureRDD(fireAlert.alertSource, fireAlert.alertType, firesFeatureFilter, false, spark)
            // A full (non change-only) run reads the whole fire archive, and
            // FireAlertsAnalysis looks up raster values for every fire point
            // before joining with the features. For small features (e.g. new
            // RW areas), drop the points that can't be in any feature first.
            if (FirePointPreFilter.isUseful(default.featureType, changeOnly))
              FirePointPreFilter(fireRDD, default.featureUris, default.featureType, featureFilter, spark)
            else
              fireRDD
          case "burned_areas" =>
            val burnedAreasUris = fireAlert.alertSource
            FeatureRDD(
              fireAlert.alertType,
              burnedAreasUris,
              ",",
              default.featureType,
              default.featureUris,
              "\t",
              firesFeatureFilter,
              featureFilter,
              spark
            )
        }

        FireAlertsAnalysis(
          featureRDD,
          default.featureType,
          featureFilter,
          spark,
          kwargs
        )
      }
    }
  }

}
