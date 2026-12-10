// Aspen is not published to a public repository yet: run "sbt publishLocal" in a checkout of it, and again after every
// change to it that should be seen here
val aspenVersion = "0.6-SNAPSHOT"

lazy val root = (project in file(".")).
  settings(

    name         := "amoebagraph",
    version      := "0.1-SNAPSHOT",
    scalaVersion := "3.7.3",
    organization := "io.github.aspen-ddp",
    homepage     := Some(url("https://github.com/aspen-ddp/amoebagraph")),

    scalacOptions ++= Seq("-feature", "-deprecation"),

    // scaffeine, scribe, scopt, os-lib and the like come with Aspen, in the versions it uses
    libraryDependencies ++= Seq(
      // The test part has the fixtures that run a whole Aspen system in memory (IntegrationTestSuite, TestNetwork)
      "io.github.aspen-ddp"  %% "aspen"      % aspenVersion % "compile->compile;test->test",
      "org.scalatest"        %% "scalatest"  % "3.2.18" % "test",
    ),

    Compile / PB.targets := Seq(
      scalapb.gen(flatPackage = true, scala3Sources = true) -> (Compile / sourceManaged).value
    ),

    // Projects built on AmoebaGraph use its test fixtures (GraphTestSuite): the tests jar is published with it
    Test / publishArtifact := true,
    Test / packageDoc / publishArtifact := false,

    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
    // Aspen's test fixtures: silences logging
    Test / testOptions += Tests.Setup(cl => cl.loadClass("io.github.aspen_ddp.aspen.TestLoggingConfig$").getField("MODULE$").get(null)),
  )
