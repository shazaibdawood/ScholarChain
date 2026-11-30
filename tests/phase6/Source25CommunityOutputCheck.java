import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.NumericType;

import static org.apache.spark.sql.functions.*;

/**
 * Independent, distributed validation of the acquired Source25 community exports.
 *
 * The validator deliberately recomputes graph predicates from edges and labels.  It never
 * collects graph or partition rows to the driver; only scalar counts and the bounded window
 * labels supplied on the command line are kept locally.
 *
 * Usage: Source25CommunityOutputCheck <output-root> <window-label> [<window-label> ...]
 */
public final class Source25CommunityOutputCheck {
  private static final double EPSILON = 1.0e-9;

  private Source25CommunityOutputCheck() {}

  private static boolean has(Dataset<Row> df, String column) {
    return Arrays.asList(df.columns()).contains(column);
  }

  private static void requireColumns(Dataset<Row> df, String relation, String... columns) {
    for (String column : columns) {
      if (!has(df, column)) throw new IllegalArgumentException(relation + " is missing " + column);
    }
  }

  private static Dataset<Row> read(SparkSession spark, Path root, String relation, String... fields) {
    Path path = root.resolve(relation);
    if (!Files.isDirectory(path)) throw new IllegalArgumentException("missing relation: " + relation);
    Dataset<Row> df = spark.read().parquet(path.toString());
    requireColumns(df, relation, fields);
    return df;
  }

  private static Dataset<Row> labelsFor(Dataset<Row> communities, String label) {
    return communities.filter(col("window_label").equalTo(lit(label)))
        .select(col("researcher_id"), col("community_id"));
  }

  private static Dataset<Row> undirected(Dataset<Row> edges, String label) {
    Dataset<Row> scoped = edges.filter(col("window_label").equalTo(lit(label)))
        .select(col("researcher_a"), col("researcher_b"));
    return scoped.unionByName(scoped.select(col("researcher_b").alias("researcher_a"),
        col("researcher_a").alias("researcher_b"))).dropDuplicates();
  }

  private static Dataset<Row> expectedParticipation(Dataset<Row> edges, Dataset<Row> labels, String label) {
    Dataset<Row> e = undirected(edges, label);
    Dataset<Row> a = labels.select(col("researcher_id").alias("a"), col("community_id").alias("own_community"));
    Dataset<Row> b = labels.select(col("researcher_id").alias("b"), col("community_id").alias("neighbor_community"));
    Dataset<Row> directed = e.join(a, e.col("researcher_a").equalTo(a.col("a")), "inner")
        .join(b, e.col("researcher_b").equalTo(b.col("b")), "inner")
        .select(col("researcher_a").alias("researcher_id"), col("researcher_b").alias("neighbor_id"),
            col("own_community"), col("neighbor_community"));
    Dataset<Row> degree = directed.groupBy("researcher_id")
        .agg(countDistinct("neighbor_id").alias("degree"));
    Dataset<Row> terms = directed.groupBy("researcher_id", "neighbor_community")
        .agg(countDistinct("neighbor_id").alias("krc"))
        .join(degree, "researcher_id")
        .withColumn("term", expr("pow(cast(krc as double) / cast(degree as double), 2.0)"));
    Dataset<Row> cross = directed.filter(col("own_community").notEqual(col("neighbor_community")))
        .groupBy("researcher_id").agg(countDistinct("neighbor_id").alias("cross_community_degree"));
    Dataset<Row> nonIsolates = terms.groupBy("researcher_id", "degree")
        .agg(expr("1.0 - sum(term)").alias("participation_coefficient"),
            countDistinct("neighbor_community").alias("distinct_neighbor_communities"))
        .join(cross, "researcher_id", "left").na().fill(0L, new String[] {"cross_community_degree"});
    return labels.select("researcher_id").dropDuplicates()
        .join(nonIsolates, "researcher_id", "left")
        .na().fill(0L, new String[] {"degree", "distinct_neighbor_communities", "cross_community_degree"})
        .na().fill(0.0, new String[] {"participation_coefficient"});
  }

  private static long noImprovingVotes(Dataset<Row> edges, Dataset<Row> communities, String label) {
    Dataset<Row> labels = labelsFor(communities, label).cache();
    Dataset<Row> e = undirected(edges, label).alias("e");
    Dataset<Row> n = labels.select(col("researcher_id").alias("neighbor_id"),
        col("community_id").alias("neighbor_community")).alias("n");
    Dataset<Row> votes = e.join(n, e.col("researcher_b").equalTo(n.col("neighbor_id")), "inner")
        .select(e.col("researcher_a").alias("researcher_id"), col("neighbor_community"))
        .groupBy("researcher_id", "neighbor_community").agg(count(lit(1)).alias("votes"));
    Dataset<Row> allOwn = labels.alias("l").join(votes.alias("v"),
        col("l.researcher_id").equalTo(col("v.researcher_id"))
            .and(col("l.community_id").equalTo(col("v.neighbor_community"))), "left")
        .select(col("l.researcher_id").alias("researcher_id"),
            coalesce(col("v.votes"), lit(0L)).alias("own_votes"));
    Dataset<Row> maxima = votes.groupBy("researcher_id").agg(max("votes").alias("max_votes"));
    long result = maxima.join(allOwn, "researcher_id")
        .filter(col("max_votes").gt(col("own_votes"))).limit(1).count();
    labels.unpersist();
    return result;
  }

  private static long participationMismatches(Dataset<Row> expected, Dataset<Row> actual, String label) {
    Dataset<Row> a = actual.filter(col("window_label").equalTo(lit(label)))
        .select(col("researcher_id").alias("id"), col("degree").cast("long").alias("actual_degree"),
            col("participation_coefficient").cast("double").alias("actual_p"),
            col("distinct_neighbor_communities").cast("long").alias("actual_distinct"),
            col("cross_community_degree").cast("long").alias("actual_cross"));
    Dataset<Row> e = expected.select(col("researcher_id").alias("id"), col("degree").cast("long"),
        col("participation_coefficient").cast("double"), col("distinct_neighbor_communities").cast("long"),
        col("cross_community_degree").cast("long"));
    long duplicateOrInvalid = a.groupBy("id").count().filter(col("count").gt(1)).limit(1).count();
    duplicateOrInvalid += a.filter(col("id").isNull().or(col("actual_degree").isNull())
        .or(col("actual_p").isNull()).or(isnan(col("actual_p")))
        .or(col("actual_distinct").isNull()).or(col("actual_cross").isNull())).limit(1).count();
    long extra = a.select("id").join(e.select("id"), "id", "left_anti").limit(1).count();
    return duplicateOrInvalid + extra + e.join(a, "id", "left")
        .filter(col("actual_degree").isNull()
            .or(col("degree").notEqual(col("actual_degree")))
            .or(abs(col("participation_coefficient").minus(col("actual_p"))).gt(EPSILON))
            .or(col("distinct_neighbor_communities").notEqual(col("actual_distinct")))
            .or(col("cross_community_degree").notEqual(col("actual_cross"))))
        .limit(1).count();
  }

  private static long summaryMismatches(Dataset<Row> communities, Dataset<Row> summaries, String label) {
    Dataset<Row> expected = communities.filter(col("window_label").equalTo(lit(label)))
        .groupBy("community_id").agg(count(lit(1)).alias("expected_count"))
        .withColumn("window_label", lit(label))
        .withColumn("entity_id", concat(col("community_id"), lit("|"), lit(label)))
        .withColumn("expected_evidence_key", concat(col("community_id"), lit("|"), lit(label)));
    Dataset<Row> actual = summaries.filter(col("window_label").equalTo(lit(label))
        .and(col("summary_type").equalTo(lit("community"))))
        .select(col("entity_id"), col("evidence_count").cast("long").alias("actual_count"),
            col("evidence_relation"), col("summary_scope"), col("evidence_key"));
    Dataset<Row> e = expected.alias("e");
    Dataset<Row> a = actual.alias("a");
    long duplicateOrInvalid = a.groupBy("entity_id").count().filter(col("count").gt(1)).limit(1).count();
    duplicateOrInvalid += a.filter(col("entity_id").isNull().or(col("actual_count").isNull())
        .or(col("evidence_relation").isNull()).or(col("summary_scope").isNull())
        .or(col("evidence_key").isNull())).limit(1).count();
    long extra = a.select("entity_id").join(e.select("entity_id"), "entity_id", "left_anti").limit(1).count();
    return duplicateOrInvalid + extra + e.join(a, e.col("entity_id").equalTo(a.col("entity_id")), "left")
        .filter(a.col("actual_count").isNull()
            .or(e.col("expected_count").notEqual(a.col("actual_count")))
            .or(a.col("evidence_relation").notEqual(lit("communities")))
            .or(a.col("summary_scope").notEqual(lit("window")))
            .or(a.col("evidence_key").notEqual(e.col("expected_evidence_key"))))
        .limit(1).count();
  }

  private static long temporalOverlapMismatches(Dataset<Row> communities, Dataset<Row> actual,
      String previous, String current) {
    Dataset<Row> p = communities.filter(col("window_label").equalTo(lit(previous)))
        .select(col("researcher_id"), col("community_id").alias("previous_community_id"));
    Dataset<Row> c = communities.filter(col("window_label").equalTo(lit(current)))
        .select(col("researcher_id"), col("community_id").alias("current_community_id"));
    Dataset<Row> intersections = p.join(c, "researcher_id")
        .groupBy("previous_community_id", "current_community_id")
        .agg(countDistinct("researcher_id").alias("intersection_count"));
    Dataset<Row> ps = p.groupBy("previous_community_id").agg(countDistinct("researcher_id").alias("previous_size"));
    Dataset<Row> cs = c.groupBy("current_community_id").agg(countDistinct("researcher_id").alias("current_size"));
    Dataset<Row> expected = intersections.join(ps, "previous_community_id").join(cs, "current_community_id")
        .withColumn("union_size", col("previous_size").plus(col("current_size")).minus(col("intersection_count")))
        .withColumn("membership_jaccard", col("intersection_count").cast("double").divide(col("union_size")))
        .withColumn("previous_window", lit(previous)).withColumn("current_window", lit(current));
    Dataset<Row> observed = actual.filter(col("previous_window").equalTo(lit(previous))
        .and(col("current_window").equalTo(lit(current))));
    Dataset<Row> e = expected.alias("e");
    Dataset<Row> o = observed.alias("o");
    long duplicateOrInvalid = o.groupBy("previous_community_id", "current_community_id").count()
        .filter(col("count").gt(1)).limit(1).count();
    duplicateOrInvalid += o.filter(col("previous_community_id").isNull().or(col("current_community_id").isNull())
        .or(col("intersection_count").isNull()).or(col("previous_size").isNull())
        .or(col("current_size").isNull()).or(col("union_size").isNull())
        .or(col("membership_jaccard").isNull()).or(isnan(col("membership_jaccard")))).limit(1).count();
    long extra = o.select("previous_community_id", "current_community_id")
        .join(e.select(col("previous_community_id"), col("current_community_id")),
            new String[] {"previous_community_id", "current_community_id"}, "left_anti").limit(1).count();
    return duplicateOrInvalid + extra + e.join(o, e.col("previous_community_id").equalTo(o.col("previous_community_id"))
            .and(e.col("current_community_id").equalTo(o.col("current_community_id"))), "left")
        .filter(o.col("intersection_count").isNull()
            .or(e.col("intersection_count").notEqual(o.col("intersection_count")))
            .or(e.col("previous_size").notEqual(o.col("previous_size")))
            .or(e.col("current_size").notEqual(o.col("current_size")))
            .or(e.col("union_size").notEqual(o.col("union_size")))
            .or(abs(e.col("membership_jaccard").minus(o.col("membership_jaccard"))).gt(EPSILON)))
        .limit(1).count();
  }

  private static long temporalMetricMismatches(Dataset<Row> expected, Dataset<Row> actual,
      String previous, String current) {
    Dataset<Row> p = expected.filter(col("window_label").equalTo(lit(previous)))
        .select(col("researcher_id"), col("participation_coefficient").alias("p_prev"),
            col("cross_community_degree").alias("c_prev"));
    Dataset<Row> c = expected.filter(col("window_label").equalTo(lit(current)))
        .select(col("researcher_id"), col("participation_coefficient").alias("p_cur"),
            col("cross_community_degree").alias("c_cur"));
    Dataset<Row> e = p.join(c, "researcher_id").withColumn("expected_dp", col("p_cur").minus(col("p_prev")))
        .withColumn("expected_dc", col("c_cur").minus(col("c_prev")));
    Dataset<Row> a = actual.filter(col("previous_window").equalTo(lit(previous))
        .and(col("current_window").equalTo(lit(current))))
        .select(col("researcher_id"), col("delta_participation_coefficient").alias("actual_dp"),
            col("delta_cross_community_degree").alias("actual_dc"));
    long duplicateOrInvalid = a.groupBy("researcher_id").count().filter(col("count").gt(1)).limit(1).count();
    duplicateOrInvalid += a.filter(col("researcher_id").isNull().or(col("actual_dp").isNull())
        .or(isnan(col("actual_dp"))).or(col("actual_dc").isNull())).limit(1).count();
    long extra = a.select("researcher_id").join(e.select("researcher_id"), "researcher_id", "left_anti").limit(1).count();
    return duplicateOrInvalid + extra + e.join(a, "researcher_id", "left")
        .filter(col("actual_dp").isNull()
            .or(abs(col("expected_dp").minus(col("actual_dp"))).gt(EPSILON))
            .or(col("expected_dc").notEqual(col("actual_dc"))))
        .limit(1).count();
  }

  private static String quote(String value) {
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  private static String json(Map<String, Object> values) {
    StringBuilder out = new StringBuilder("{");
    boolean first = true;
    for (Map.Entry<String, Object> entry : values.entrySet()) {
      if (!first) out.append(',');
      first = false;
      out.append(quote(entry.getKey())).append(':');
      Object value = entry.getValue();
      if (value instanceof Boolean || value instanceof Number) out.append(value);
      else out.append(quote(String.valueOf(value)));
    }
    return out.append('}').toString();
  }

  public static void main(String[] args) {
    if (args.length < 2) throw new IllegalArgumentException("usage: Source25CommunityOutputCheck <output-root> <window-label> [<window-label> ...]");
    Path root = Paths.get(args[0]).toAbsolutePath().normalize();
    List<String> windows = new ArrayList<>(Arrays.asList(args).subList(1, args.length));
    SparkSession spark = SparkSession.builder().appName("source25-community-output-check")
        .master("local[2]").config("spark.ui.enabled", "false").getOrCreate();
    Map<String, Object> report = new LinkedHashMap<>();
    List<String> unassessed = new ArrayList<>();
    boolean pass = true;
    try {
      Dataset<Row> communities = read(spark, root, "communities", "researcher_id", "community_id", "converged",
          "validity_status", "schedule_passes", "iterations", "window_label");
      Dataset<Row> edges = read(spark, root, "edges", "researcher_a", "researcher_b", "window_label");
      Dataset<Row> researchers = read(spark, root, "researchers", "researcher_id");
      Dataset<Row> participation = read(spark, root, "participation", "researcher_id", "degree",
          "participation_coefficient", "distinct_neighbor_communities", "cross_community_degree", "window_label");
      Dataset<Row> summaries = read(spark, root, "semantic-summaries", "entity_id", "summary_type", "evidence_count",
          "evidence_relation", "evidence_key", "summary_scope", "window_label");
      Dataset<Row> overlap = read(spark, root, "temporal-community-overlap", "previous_community_id", "current_community_id",
          "intersection_count", "previous_size", "current_size", "union_size", "membership_jaccard",
          "previous_window", "current_window");
      Dataset<Row> deltas = read(spark, root, "temporal-metric-deltas", "researcher_id", "delta_participation_coefficient",
          "delta_cross_community_degree", "previous_window", "current_window");

      long invalid = communities.filter(col("converged").isNull()
          .or(col("converged").notEqual(lit(true)))
          .or(col("validity_status").isNull())
          .or(col("validity_status").notEqual(lit("valid")))
          .or(col("schedule_passes").isNull()).or(col("schedule_passes").lt(0))
          .or(col("schedule_passes").gt(col("iterations")))
          .or(col("schedule_passes").notEqual(col("schedule_passes").cast("long")))).limit(1).count();
      boolean numericSchedule = communities.schema().apply("schedule_passes").dataType() instanceof NumericType;
      long duplicateLabels = communities.groupBy("researcher_id", "window_label").count()
          .filter(col("count").gt(1)).limit(1).count();
      pass &= numericSchedule && invalid == 0L && duplicateLabels == 0L;
      report.put("community_metadata_violations", invalid + duplicateLabels);

      long coverageViolations = 0L, voteViolations = 0L, participationViolations = 0L, summaryViolations = 0L;
      for (String window : windows) {
        Dataset<Row> ids = researchers.select("researcher_id").dropDuplicates();
        Dataset<Row> actualIds = communities.filter(col("window_label").equalTo(lit(window)))
            .select("researcher_id").dropDuplicates();
        coverageViolations += ids.join(actualIds, "researcher_id", "left_anti").limit(1).count();
        coverageViolations += actualIds.join(ids, "researcher_id", "left_anti").limit(1).count();
        voteViolations += noImprovingVotes(edges, communities, window);
        Dataset<Row> expected = expectedParticipation(edges, labelsFor(communities, window), window);
        Dataset<Row> actualParticipation = participation.filter(col("window_label").equalTo(lit(window)));
        participationViolations += actualParticipation.groupBy("researcher_id").count()
            .filter(col("count").gt(1)).limit(1).count();
        participationViolations += participationMismatches(expected, participation, window);
        summaryViolations += summaryMismatches(communities, summaries, window);
      }
      pass &= coverageViolations == 0 && voteViolations == 0 && participationViolations == 0 && summaryViolations == 0;
      report.put("population_coverage_violations", coverageViolations);
      report.put("no_improving_label_vote_violations", voteViolations);
      report.put("participation_arithmetic_violations", participationViolations);
      report.put("community_summary_violations", summaryViolations);

      long overlapViolations = 0L, deltaViolations = 0L;
      if (windows.size() < 2) {
        unassessed.add("temporal-community-overlap: fewer than two configured windows");
        unassessed.add("temporal-metric-deltas: fewer than two configured windows");
      }
      for (int i = 1; i < windows.size(); i++) {
        String previous = windows.get(i - 1), current = windows.get(i);
        overlapViolations += temporalOverlapMismatches(communities, overlap, previous, current);
        Dataset<Row> prev = expectedParticipation(edges, labelsFor(communities, windows.get(i - 1)), windows.get(i - 1));
        Dataset<Row> cur = expectedParticipation(edges, labelsFor(communities, windows.get(i)), windows.get(i));
        Dataset<Row> expected = prev.withColumn("window_label", lit(windows.get(i - 1)))
            .unionByName(cur.withColumn("window_label", lit(windows.get(i))));
        deltaViolations += temporalMetricMismatches(expected, deltas, previous, current);
      }
      pass &= overlapViolations == 0 && deltaViolations == 0;
      report.put("temporal_overlap_violations", overlapViolations);
      report.put("temporal_participation_delta_violations", deltaViolations);
      report.put("status", pass ? "PASS" : "FAIL");
      report.put("output_root", root.toString());
      report.put("windows", String.join(",", windows));
      report.put("unassessed", String.join(",", unassessed));
      System.out.println(json(report));
    } finally {
      spark.stop();
    }
    if (!pass) System.exit(1);
  }
}
