import Dependencies._

name := "treecoverloss"
organization := "org.globalforestwatch"
licenses := Seq(
  "Apache-2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0.html")
)

scalaVersion := Version.scala
ThisBuild  / scalaVersion := Version.scala

scalacOptions ++= Seq(
  "-deprecation",
  "-unchecked",
  "-feature",
  "-language:implicitConversions",
  "-language:reflectiveCalls",
  "-language:higherKinds",
  "-language:postfixOps",
  "-language:existentials",
  "-language:experimental.macros",
  "-Ypartial-unification", // Required by Cats
  "-Ywarn-unused-import",
  "-Yrangepos"
)
publishMavenStyle := true
Test / publishArtifact := false
pomIncludeRepository := { _ =>
  false
}
addCompilerPlugin(
  "org.spire-math" % "kind-projector" % "0.9.4" cross CrossVersion.binary
)
addCompilerPlugin(
  "org.scalamacros" %% "paradise" % "2.1.1" cross CrossVersion.full
)

resolvers ++= Seq(
  "GeoSolutions" at "https://maven.geo-solutions.it/",
  "LT-releases" at "https://repo.locationtech.org/content/groups/releases",
  "LT-snapshots" at "https://repo.eclipse.org/content/groups/snapshots",
  "OSGeo" at "https://repo.osgeo.org/repository/release/",
  "Open Source Geospatial Foundation Repository" at "https://repo.osgeo.org/repository/release/",
  "Apache Software Foundation Snapshots" at "https://repository.apache.org/content/groups/snapshots",
  "Java.net repository" at "https://download.java.net/maven/2",
  "Artifacts" at "https://mvnrepository.com/artifact",
  "Sonatype Releases" at "https://oss.sonatype.org/content/repositories/snapshots/",
  "jitpack" at "https://jitpack.io",
  "maven2" at "https://repo1.maven.org/maven2",
  //  "Geotools Wrapper" at "https://mvnrepository.com/artifact/org.datasyslab/geotools-wrapper",
  "Geotools Metadata" at "https://mvnrepository.com/artifact/org.geotools/gt-metadata",
  Resolver.bintrayRepo("azavea", "geotrellis")
)


libraryDependencies ++= Seq(
  sparkCore,
  sparkSQL,
  sparkHive,
  frameless,
  hadoopAws,
  hadoopCommon,
  hadoopMapReduceClientCore,
  logging,
  decline,
  paranamer,
  scalatest % Test,
  scalactic % Test,
  geotrellisSpark,
  geotrellisSparkTestKit % Test,
  sparkFastTests % Test,
  geotrellisS3,
  geotrellisGdal,
  geotrellisGdalWarp,  //May need to comment out to run with GDAL 3.1.2. For carbonflux package run using model v1.4.0, didn't have this line
  sedonaCore,
  sedonaSQL,
  breeze,
  breezeNatives,
  breezeViz,
  sparkDaria,
  "org.datasyslab" % "geotools-wrapper" % "geotools-24.1",
  "org.wololo" % "jts2geojson" % "0.14.3",
  jts
)

dependencyOverrides += "com.google.guava" % "guava" % "20.0"

assembly / assemblyShadeRules := {
  val shadePackage = "org.globalforestwatch.shaded"
  Seq(
    ShadeRule.rename("shapeless.**" -> s"$shadePackage.shapeless.@1").inAll,
    ShadeRule.rename("cats.kernel.**" -> s"$shadePackage.cats.kernel.@1").inAll
  )
}

// auto imports for local SBT console
// can be used with `test:console` command
console / initialCommands :=
  """
import java.net._
//import geotrellis.raster._
//import geotrellis.vector._
//import geotrellis.vector.io._
//import geotrellis.spark._
//import geotrellis.spark.tiling._
//import geotrellis.contrib.vlm._
//import geotrellis.contrib.vlm.gdal._
//import geotrellis.contrib.vlm.geotiff._
//import geotrellis.vector.io.wkt.WKT

import org.apache.spark.rdd._
import org.apache.spark.sql._
import org.apache.spark.{SparkConf, SparkContext}

import org.globalforestwatch.summarystats.treecoverloss._
import org.globalforestwatch.util._

//
//val conf = new SparkConf().
//setAppName("Tree Cover Loss Console").
//set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
////.set("spark.kryo.registrator", "geotrellis.spark.io.kryo.KryoRegistrator")
//
//implicit val spark: SparkSession = SparkSession.builder.config(conf).getOrCreate
//implicit val sc: SparkContext = spark.sparkContext
"""

// settings for local testing
Compile / run := Defaults.runTask(Compile / fullClasspath, Compile / run / mainClass, Compile / run / runner).evaluated
Compile / runMain := Defaults.runMainTask(Compile / fullClasspath , Compile / runMain / runner)

Test / fork := true
Test / parallelExecution := false
Test / testOptions += Tests.Argument("-oD")
Test / javaOptions ++= Seq("-Xms1024m", "-Xmx8144m", "-Djts.overlay=ng")
Test / envVars := Map("AWS_REQUEST_PAYER" -> "requester")

// Settings for sbt-assembly plugin which builds fat jars for use by spark jobs
assembly / test := {}
assembly / assemblyMergeStrategy  := {
  case "reference.conf" => MergeStrategy.concat
  case "application.conf" => MergeStrategy.concat
  // both GeoSpark and Geotrellis bring in this library, need to use GeoSpark version
  case PathList("org", "geotools", xs@_*) => MergeStrategy.first
  case PathList("META-INF", xs@_*) =>
    xs match {
      case ("MANIFEST.MF" :: Nil) => MergeStrategy.discard
      // Concatenate everything in the services directory to keep GeoTools happy.
      case ("services" :: _ :: Nil) =>
        MergeStrategy.concat
      // Concatenate these to keep JAI happy.
      case ("javax.media.jai.registryFile.jai" :: Nil) |
           ("registryFile.jai" :: Nil) | ("registryFile.jaiext" :: Nil) =>
        MergeStrategy.concat
      case (name :: Nil) => {
        // Must exclude META-INF/*.([RD]SA|SF) to avoid "Invalid signature file digest for Manifest main attributes" exception.
        if (name.endsWith(".RSA") || name.endsWith(".DSA") || name.endsWith(
          ".SF"
        ))
          MergeStrategy.discard
        else
          MergeStrategy.first
      }
      case _ => MergeStrategy.first
    }
  case _ => MergeStrategy.first
}

// Settings from sbt-lighter plugin that will automate creating and submitting this job to EMR
import sbtlighter._
import com.amazonaws.services.elasticmapreduce.model.Tag
import scala.sys.process.{Process, ProcessLogger}
import scala.util.Try

//  Email of whoever is signed in to AWS with SSO, from the end of their ARN
//  (arn:aws:sts::058755926933:assumed-role/AWSReservedSSO_.../David.Gibbs@wri.org).
//  Used for their S3 folder (the same folder the ArcPy client uses) and the wri:owner tag.
//  sbt-lighter reads these when sbt starts, so this runs once per sbt session.
lazy val awsSsoEmail: Option[String] =
  Try(
    Process(Seq("aws", "sts", "get-caller-identity", "--query", "Arn", "--output", "text"))
      .!!(ProcessLogger(_ => ()))
      .trim
  ).toOption
    .map(_.split("/").last)
    .filter(_.contains("@"))

lazy val awsUserFolder: String = awsSsoEmail.map(_.split("@").head).getOrElse {
  println("[warn] No AWS SSO login found: EMR jars and logs would go to s3://wri-lcl-users/unknown-user/")
  "unknown-user"
}

lazy val awsOwnerTag: String = awsSsoEmail.map(_.toLowerCase).getOrElse("gfw@wri.org")

//  EMR clusters run in the land-research AWS account (058755926933).
//  sbt-lighter's AWS SDK can't read SSO profiles, so export SSO credentials before starting sbt:
//    export AWS_PROFILE=<your profile>
//    aws sso login
//    eval "$(aws configure export-credentials --format env)"

//  Always check Spot prices for instance type and select subnet based on best price
//  Land-research public subnets:
//  us-east-1a: subnet-077d15645388386b6 (ec2-job-runner)
//  us-east-1b: subnet-05018eeb01bcd616e (data-science-instance, also used by the ArcPy client)
//  us-east-1c: subnet-07ee869202bd4c2b9 (ec2-job-runner)
//  us-east-1d: subnet-00c31ebfab33cbbe4 (ec2-job-runner)
//  us-east-1e: subnet-050cfa3d415bd1d78 (ec2-job-runner)
//  us-east-1f: subnet-0a6f8c1b775ebca4e (ec2-job-runner)

sparkEmrRelease := "emr-6.1.0"
sparkAwsRegion := "us-east-1"
sparkEmrApplications := Seq("Spark", "Zeppelin", "Ganglia")
sparkS3JarFolder := s"s3://wri-lcl-users/$awsUserFolder/geotrellis/jars"
sparkS3LogUri := Some(s"s3://wri-lcl-users/$awsUserFolder/geotrellis/logs")
sparkSubnetId := Some("subnet-05018eeb01bcd616e")
sparkInstanceCount := 201 // 201 for carbonflux and carbon_sensitivity
//sparkInstanceCount := 10 // for running test areas in EMR
sparkMasterType := "r4.2xlarge"
sparkCoreType := "r4.2xlarge"
sparkMasterEbsSize := Some(10)
sparkCoreEbsSize := Some(10)
//sparkMasterPrice := Some(3.0320)
sparkCorePrice := Some(0.532)
sparkClusterName := s"geotrellis-treecoverloss"
sparkEmrServiceRole := "arn:aws:iam::058755926933:role/service-role/AmazonEMR-ServiceRole-20260803T135105"
sparkInstanceRole := "AmazonEMR-InstanceProfile-20260803T135050"
// No EC2 key pair: connect to cluster nodes with SSM Session Manager instead of SSH.

//// For carbonflux runs
//sparkEmrBootstrap := List(
//  BootstrapAction(
//    "Install GDAL 3.1.2 dependencies",
//    "s3://gfw-pipelines/geotrellis/bootstrap/gdal.sh",
//    "3.1.2"
//  )
//)

// For other runs, including treecoverloss ArcPy client jars
sparkEmrBootstrap := List(
  BootstrapAction(
    "Install GDAL 3.8.3 dependencies",
    "s3://wri-lcl-users/geotrellis/bootstrap/gdal-3.8.3.sh",
    "3.8.3"
  )
)

sparkRunJobFlowRequest := sparkRunJobFlowRequest.value
  .withTags(new Tag("Job", "Carbon Flux Analysis Geotrellis"))
  .withTags(new Tag("Project Lead", "David Gibbs"))
  .withTags(new Tag("Name", "geotrellis-treecoverloss"))
  .withTags(new Tag("wri:program", "Global Nature Watch"))
  .withTags(new Tag("wri:project", "Forest Carbon Flux Model"))
  .withTags(new Tag("wri:owner", awsOwnerTag))
sparkEmrConfigs := List(
  // reference to example by geotrellis: https://github.com/geotrellis/geotrellis-spark-job.g8/blob/master/src/main/g8/build.sbt#L70-L91
//  EmrConfig("spark").withProperties("maximizeResourceAllocation" -> "true"),
  EmrConfig("emrfs-site").withProperties("fs.s3.useRequesterPaysHeader" -> "true"),
  EmrConfig("spark-defaults").withProperties(
    // https://aws.amazon.com/blogs/big-data/best-practices-for-successfully-managing-memory-for-apache-spark-applications-on-amazon-emr/
    //    Best practice 1: Choose the right type of instance for each of the node types in an Amazon EMR cluster.
    //    Doing this is one key to success in running any Spark application on Amazon EMR.
    //
    //    Best practice 2: Set spark.dynamicAllocation.enabled to true only if the numbers are properly determined
    //    for spark.dynamicAllocation.initialExecutors/minExecutors/maxExecutors parameters. Otherwise,
    //    set spark.dynamicAllocation.enabled to false and control the driver memory, executor memory,
    //    and CPU parameters yourself. To do this, calculate and set these properties manually for each
    //    application (see the example following).

    // spark.executor.cores -> always 5 cCPU
    // Number of executors = (total number of virtual cores per instance - 1)/ spark.executors.cores //9
    // Total executor memory = total RAM per instance / number of executors per instance //42
    // spark.executors.memory -> total executor memory * 0.90
    // spark.yarn.executor.memoryOverhead -> total executor memory * 0.10
    // spark.driver.memory = spark.executors.memory
    // spark.driver.cores= spark.executors.cores
    // spark.executor.instances = (number of executors per instance * number of core instances) minus 1 for the driver
    // spark.default.parallelism = spark.executor.instances * spark.executors.cores * 2
    // spark.sql.shuffle.partitions = spark.default.parallelism

    "spark.dynamicAllocation.enabled" -> "false",
    "spark.executor.cores" -> "1", //5",
    "spark.executor.memory" -> "5652m", //37G
    "spark.executor.memoryOverhead" -> "2g", //5G
    "spark.driver.cores" -> "1",
    "spark.driver.memory" -> "6652m",
    "spark.executor.instances" -> "1599", // 1599 for carbonflux and carbon_sensitivity
    "spark.default.parallelism" -> "15990", // 15990 for carbonflux and carbon_sensitivity
    "spark.sql.shuffle.partitions" -> "15990", // 15990 for carbonflux and carbon_sensitivity

    "spark.shuffle.spill.compress" -> "true",
    "spark.driver.maxResultSize" -> "3G",
    "spark.shuffle.compress" -> "true",
    "spark.yarn.appMasterEnv.LD_LIBRARY_PATH" -> "/usr/local/miniconda/lib/:/usr/local/lib",
    "spark.rdd.compress" -> "true",
    "spark.shuffle.service.enabled" -> "true",
    "spark.executorEnv.LD_LIBRARY_PATH" -> "/usr/local/miniconda/lib/:/usr/local/lib",
    "spark.dynamicAllocation.enabled" -> "true",

//   // Use these GC strategy as default
//   "spark.driver.defaultJavaOptions" -> "-XX:+UseParallelGC -XX:+UseParallelOldGC -XX:OnOutOfMemoryError='kill -9 %p'",
//   "spark.executor.defaultJavaOptions" -> "-XX:+UseParallelGC -XX:+UseParallelOldGC -XX:OnOutOfMemoryError='kill -9 %p'",

    //    "spark.kryoserializer.buffer.max" -> "2047m",

    // Best practice 4: Always set up a garbage collector when handling large volume of data through Spark.
    // Use these GC strategy to avoid java.lang.OutOfMemoryError: GC overhead limit exceeded
     "spark.executor.defaultJavaOptions" -> "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'",
     "spark.driver.defaultJavaOptions" -> "-XX:+UseG1GC -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeConcMark -XX:InitiatingHeapOccupancyPercent=35 -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:OnOutOfMemoryError='kill -9 %p'",

    // set this environment variable for GDAL to use request payer method for S3 files.
    // Added some of these to resolve 503 errors using 200 worker instances.
    "spark.executorEnv.AWS_REQUEST_PAYER" -> "requester",
    "spark.yarn.appMasterEnv.AWS_REQUEST_PAYER" -> "requester",
    "spark.executorEnv.GDAL_HTTP_MAX_RETRY" -> "10",
    "spark.yarn.appMasterEnv.GDAL_HTTP_MAX_RETRY" -> "3",
    "spark.executorEnv.GDAL_DISABLE_READDIR_ON_OPEN" -> "EMPTY_DIR",
    "spark.yarn.appMasterEnv.GDAL_DISABLE_READDIR_ON_OPEN" -> "EMPTY_DIR",
    "spark.executorEnv.GDAL_HTTP_RETRY_DELAY" -> "10",
    "spark.yarn.appMasterEnv.GDAL_HTTP_RETRY_DELAY" -> "10"


),
  //  EmrConfig("spark-env").withProperties(
  //    "LD_LIBRARY_PATH" -> "/usr/local/lib"
  //  ),
  EmrConfig("yarn-site").withProperties(
    //     Best practice 5: Always set the virtual and physical memory check flag to false.
    "yarn.resourcemanager.am.max-attempts" -> "1",
    "yarn.nodemanager.vmem-check-enabled" -> "false",
    "yarn.nodemanager.pmem-check-enabled" -> "false"
  )
)
