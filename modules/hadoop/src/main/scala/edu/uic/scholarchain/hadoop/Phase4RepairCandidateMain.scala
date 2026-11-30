package edu.uic.scholarchain.hadoop

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

/** Small bounded fixture runner for the Phase 4 candidate reducer repair. The input is ordinary
  * key<TAB>BlockEntity JSON, so Hadoop still performs its mapper, partition, shuffle and reducer
  * path for conflicting values. Usage: fixture output reducers gzip maxBlockSize maxRecords
  * maxInputBytes runId snapshot featureVersion policyVersion
  */
object Phase4RepairCandidateMain {
  def main(args: Array[String]): Unit = {
    require(
      args.length == 11,
      "usage: Phase4RepairCandidateMain <fixture> <output> <reducers> <gzip:true|false> <maxBlockSize> <maxRecords> <maxInputBytes> <runId> <snapshot> <featureVersion> <policyVersion>"
    )
    val fixture = new Path(args(0)); val output = new Path(args(1))
    val reducers = args(2).toInt;
    val gzip = args(3) match {
      case "true"  => true
      case "false" => false
      case _       => throw IllegalArgumentException("gzip must be true or false")
    }
    val cap = args(4).toInt; val maxRecords = args(5).toInt; val maxInputBytes = args(6).toLong
    val runId = args(7); val snapshot = args(8); val featureVersion = args(9);
    val policyVersion = args(10)
    require(
      reducers > 0 && cap > 0 && maxRecords > 0 && maxInputBytes > 0 && runId.nonEmpty && snapshot.nonEmpty && featureVersion.nonEmpty && policyVersion.nonEmpty,
      "bounds and metadata must be non-empty and positive"
    )
    val conf = new Configuration()
    val fixtureFs = fixture.getFileSystem(conf)
    require(
      fixtureFs.exists(fixture) && fixtureFs.getFileStatus(fixture).getLen <= maxInputBytes,
      "fixture exceeds maxInputBytes or does not exist"
    )
    conf.setInt("phase4.maxBlockSize", cap)
    conf.setInt("phase4.maxRecords", maxRecords)
    conf.setLong("phase4.maxInputBytes", maxInputBytes)
    conf.set("phase4.runId", runId); conf.set("phase4.snapshot", snapshot)
    conf.set("phase4.featureVersion", featureVersion);
    conf.set("phase4.policyVersion", policyVersion)
    conf.set("phase4.frameworkName", "local")
    conf.set("mapreduce.framework.name", "local")
    conf.setBoolean("mapreduce.map.output.compress", gzip)
    conf.set("mapreduce.map.output.compress.codec", "org.apache.hadoop.io.compress.GzipCodec")
    conf.setBoolean("mapreduce.output.fileoutputformat.compress", gzip)
    conf.set(
      "mapreduce.output.fileoutputformat.compress.codec",
      "org.apache.hadoop.io.compress.GzipCodec"
    )
    val fs = output.getFileSystem(conf)
    require(!fs.exists(output), "repair fixture output already exists")
    val job = Phase4AdditionalJobs.candidates(conf, fixture, output)
    job.setNumReduceTasks(reducers)
    require(job.waitForCompletion(true), "candidate repair fixture Hadoop job failed")
  }
}
