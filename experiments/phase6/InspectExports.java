import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

/** Independent scalar-only Parquet reconciliation; it is not the Phase 6 producer. */
public final class InspectExports {
  private static final String[] RELATIONS = {
      "nodes", "researchers", "works", "topics", "institutions", "venues", "authorships",
      "work-observations", "work-year-conflicts", "authorship-observations", "resolution-decisions", "pair-candidates", "edges", "edge-evidence",
      "metrics", "maximum-team-evidence", "components", "communities", "community-edges",
      "participation", "coreness", "temporal-community-overlap", "temporal-component-overlap",
      "temporal-metric-deltas", "paths", "semantic-summaries", "source-validation", "source-integrity-violations", "load-manifests"
  };

  private static String quote(String value) {
    return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
  }

  private static String number(Object value) {
    return value == null ? "null" : value.toString();
  }

  private static boolean has(Path path) {
    try { return Files.exists(path) && Files.isDirectory(path); }
    catch (SecurityException ex) { return false; }
  }

  private static long physicalParquetFileCount(Path relationPath) throws IOException {
    try (java.util.stream.Stream<Path> paths = Files.walk(relationPath)) {
      return paths.filter(Files::isRegularFile).filter(path -> path.getFileName().toString().endsWith(".parquet")).count();
    }
  }

  private static Map<String, Long> manifestCounts(Path manifest) throws IOException {
    Map<String, Long> counts = new LinkedHashMap<>();
    if (!Files.exists(manifest)) return counts;
    String text = Files.readString(manifest, StandardCharsets.UTF_8);
    Matcher matcher = Pattern.compile("\\\"relation\\\"\\s*:\\s*\\\"([^\\\"]+)\\\".*?\\\"(?:row_count|count)\\\"\\s*:\\s*(\\d+)", Pattern.DOTALL).matcher(text);
    while (matcher.find()) counts.put(matcher.group(1), Long.parseLong(matcher.group(2)));
    return counts;
  }

  private static void appendDistribution(StringBuilder out, Dataset<Row> df, String column) {
    if (!java.util.Arrays.asList(df.columns()).contains(column)) { out.append("null"); return; }
    List<Row> rows = df.groupBy(column).count().orderBy(column).limit(128).collectAsList();
    out.append("[");
    for (int i = 0; i < rows.size(); i++) {
      if (i > 0) out.append(",");
      out.append("{").append(quote(column)).append(":").append(quote(String.valueOf(rows.get(i).get(0))))
          .append(",\"count\":").append(rows.get(i).getLong(1)).append("}");
    }
    out.append("]");
  }

  private static String windowValue(Row row) {
    return row.get(0) == null ? "null" : quote(String.valueOf(row.get(0)));
  }

  private static void appendMetricQuantiles(StringBuilder out, Dataset<Row> df, String column) {
    if (!hasColumn(df, column)) { out.append("null"); return; }
    Row s = df.agg(avg(column), min(column), max(column)).first();
    double[] q = df.stat().approxQuantile(column, new double[] {0.25, 0.50, 0.75}, 0.0);
    out.append("{\"avg\":").append(number(s.get(0))).append(",\"min\":").append(number(s.get(1)))
        .append(",\"max\":").append(number(s.get(2))).append(",\"q25\":").append(q[0])
        .append(",\"q50\":").append(q[1]).append(",\"q75\":").append(q[2]).append("}");
  }

  private static void appendWindowMetricDistributions(StringBuilder out, Dataset<Row> df) {
    if (!hasColumn(df, "window_label")) { out.append("null"); return; }
    List<Row> windows = df.select("window_label").dropDuplicates().orderBy("window_label").collectAsList();
    String[] metrics = {"P_r", "C_r", "T_r", "A_r", "M_r", "W_r"};
    out.append("[");
    for (int i = 0; i < windows.size(); i++) {
      if (i > 0) out.append(",");
      Dataset<Row> scoped = df.filter(col("window_label").equalTo(windows.get(i).get(0)));
      out.append("{\"windowLabel\":").append(windowValue(windows.get(i)))
          .append(",\"researcherCount\":").append(hasColumn(scoped, "researcher_id") ? scoped.select("researcher_id").dropDuplicates().count() : 0)
          .append(",\"metrics\":{");
      for (int m = 0; m < metrics.length; m++) {
        if (m > 0) out.append(",");
        out.append(quote(metrics[m])).append(":"); appendMetricQuantiles(out, scoped, metrics[m]);
      }
      out.append("}}");
    }
    out.append("]");
  }

  private static void appendWindowComponentSummaries(StringBuilder out, Dataset<Row> df) {
    if (!hasColumn(df, "window_label")) { out.append("null"); return; }
    List<Row> windows = df.select("window_label").dropDuplicates().orderBy("window_label").collectAsList();
    out.append("[");
    for (int i = 0; i < windows.size(); i++) {
      if (i > 0) out.append(",");
      Dataset<Row> scoped = df.filter(col("window_label").equalTo(windows.get(i).get(0)));
      long population = hasColumn(scoped, "researcher_id") ? scoped.select("researcher_id").dropDuplicates().count() : 0L;
      Row s = scoped.agg(max("component_size"), countDistinct("component_id"),
          sum(when(col("component_size").equalTo(1), 1).otherwise(0))).first();
      double largest = s.get(0) == null ? 0.0 : ((Number) s.get(0)).doubleValue();
      out.append("{\"windowLabel\":").append(windowValue(windows.get(i)))
          .append(",\"populationCount\":").append(population)
          .append(",\"componentCount\":").append(number(s.get(1)))
          .append(",\"largestSize\":").append(number(s.get(0)))
          .append(",\"singletonCount\":").append(number(s.get(2)))
          .append(",\"largestFraction\":").append(population == 0 ? "0.0" : Double.toString(largest / population)).append("}");
    }
    out.append("]");
  }

  private static void appendWindowCommunitySummary(StringBuilder out, Dataset<Row> communities, Dataset<Row> communityEdges) {
    if (!hasColumn(communities, "window_label")) { out.append("null"); return; }
    List<Row> windows = communities.select("window_label").dropDuplicates().orderBy("window_label").collectAsList();
    out.append("[");
    for (int i = 0; i < windows.size(); i++) {
      if (i > 0) out.append(",");
      Object window = windows.get(i).get(0);
      Dataset<Row> scoped = communities.filter(col("window_label").equalTo(window));
      if (communityEdges == null || !hasColumn(communityEdges, "window_label"))
        throw new IllegalArgumentException("community-edges relation with window_label is required for community summaries");
      long edgeCount = communityEdges.filter(col("window_label").equalTo(window)).count();
      out.append("{\"windowLabel\":").append(windowValue(windows.get(i)))
          .append(",\"communityCount\":").append(scoped.select("community_id").dropDuplicates().count())
          .append(",\"populationCount\":").append(scoped.select("researcher_id").dropDuplicates().count())
          .append(",\"edgeCount\":").append(edgeCount).append("}");
    }
    out.append("]");
  }

  private static void appendReasonDistribution(StringBuilder out, Dataset<Row> df) {
    if (!hasColumn(df, "reason")) { out.append("null"); return; }
    List<Row> rows = df.groupBy("reason").count().orderBy("reason").collectAsList();
    out.append("[");
    for (int i = 0; i < rows.size(); i++) {
      if (i > 0) out.append(",");
      out.append("{\"reason\":").append(quote(String.valueOf(rows.get(i).get(0))))
          .append(",\"count\":").append(rows.get(i).getLong(1)).append("}");
    }
    out.append("]");
  }

  private static boolean hasColumn(Dataset<Row> df, String name) {
    return java.util.Arrays.asList(df.columns()).contains(name);
  }

  private static long missingColumns(Dataset<Row> df, String... names) {
    for (String name : names) if (!hasColumn(df, name)) return 1L;
    return 0L;
  }

  private static long nullCount(Dataset<Row> df, String column) {
    return hasColumn(df, column) ? df.filter(col(column).isNull()).count() : 1L;
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 4 || !args[0].equals("--output-root") || !args[2].equals("--report"))
      throw new IllegalArgumentException("usage: InspectExports --output-root <root> --report <json> [--bounded-json <file> --max-json-rows <n>] [--load-manifest-json <file>]");
    Path root = Paths.get(args[1]).toAbsolutePath().normalize();
    Path report = Paths.get(args[3]).toAbsolutePath().normalize();
    Path jsonRoot = null; Path boundedJson = null; Path loadManifestJson = null; long maxJsonRows = 0;
    for (int i = 4; i < args.length; i++) {
      if (args[i].equals("--json-root") && i + 1 < args.length) jsonRoot = Paths.get(args[++i]).toAbsolutePath().normalize();
      else if (args[i].equals("--bounded-json") && i + 1 < args.length) boundedJson = Paths.get(args[++i]).toAbsolutePath().normalize();
      else if (args[i].equals("--max-json-rows") && i + 1 < args.length) maxJsonRows = Long.parseLong(args[++i]);
      else if (args[i].equals("--load-manifest-json") && i + 1 < args.length) loadManifestJson = Paths.get(args[++i]).toAbsolutePath().normalize();
      else throw new IllegalArgumentException("unknown inspector option: " + args[i]);
    }
    if ((jsonRoot != null || boundedJson != null) && maxJsonRows <= 0) throw new IllegalArgumentException("--max-json-rows is required with bounded JSON output");
    if (jsonRoot != null && boundedJson != null) throw new IllegalArgumentException("choose one bounded JSON output mode");
    SparkSession spark = SparkSession.builder().appName("phase6-export-inspector").master("local[2]")
        .config("spark.ui.enabled", "false").getOrCreate();
    try {
      Map<String, Long> manifest = manifestCounts(root.resolve("manifests/run.json"));
      Map<String, Dataset<Row>> frames = new LinkedHashMap<>();
      Map<String, Long> semanticChecks = new LinkedHashMap<>();
      StringBuilder bounded = new StringBuilder("{"); boolean boundedFirst = true;
      StringBuilder out = new StringBuilder("{\"inspector\":\"phase6-export-inspector-v1\",\"outputRoot\":")
          .append(quote(root.toString())).append(",\"relations\":{");
      boolean first = true;
      for (String relation : RELATIONS) {
        Path relationPath = root.resolve(relation);
        if (!has(relationPath)) continue;
        Dataset<Row> df = spark.read().parquet(relationPath.toString());
        frames.put(relation, df);
        if (relation.equals("communities") && !frames.containsKey("community-edges")) {
          Path communityEdgesPath = root.resolve("community-edges");
          if (has(communityEdgesPath)) frames.put("community-edges", spark.read().parquet(communityEdgesPath.toString()));
        }
        long actual = df.count();
        int observedPartitions = df.rdd().getNumPartitions();
        long physicalFiles = physicalParquetFileCount(relationPath);
        if (jsonRoot != null) {
          if (actual > maxJsonRows) throw new IllegalArgumentException("bounded JSON export refused for " + relation + ": " + actual + " rows > " + maxJsonRows);
          Path jsonRelation = jsonRoot.resolve(relation);
          Files.createDirectories(jsonRelation);
          Files.write(jsonRelation.resolve("part-00000.jsonl"), df.toJSON().collectAsList(), StandardCharsets.UTF_8);
        }
        if (boundedJson != null) {
          if (actual > maxJsonRows) throw new IllegalArgumentException("bounded JSON export refused for " + relation + ": " + actual + " rows > " + maxJsonRows);
          if (!boundedFirst) bounded.append(","); boundedFirst = false;
          bounded.append(quote(relation)).append(":");
          List<String> rows = df.toJSON().collectAsList();
          bounded.append("[");
          for (int i = 0; i < rows.size(); i++) { if (i > 0) bounded.append(","); bounded.append(rows.get(i)); }
          bounded.append("]");
        }
        if (!first) out.append(","); first = false;
        out.append(quote(relation)).append(":{\"actualCount\":").append(actual)
            .append(",\"manifestCount\":").append(manifest.containsKey(relation) ? manifest.get(relation) : "null")
            .append(",\"observedReadPartitionCount\":").append(observedPartitions)
            .append(",\"physicalParquetFileCount\":").append(physicalFiles)
            .append(",\"schema\":").append(quote(df.schema().json())).append(",\"schemaFields\":[");
        String[] fields = df.columns();
        for (int i = 0; i < fields.length; i++) { if (i > 0) out.append(","); out.append(quote(fields[i])); }
        out.append("]");
        if (relation.equals("metrics")) {
          Row s = df.agg(avg("P_r"), min("P_r"), max("P_r"), avg("C_r"), min("W_r"), max("W_r"), countDistinct("researcher_id")).first();
          out.append(",\"metricSummary\":{\"avgP\":").append(number(s.get(0))).append(",\"minP\":").append(number(s.get(1)))
              .append(",\"maxP\":").append(number(s.get(2))).append(",\"avgC\":").append(number(s.get(3)))
              .append(",\"minW\":").append(number(s.get(4))).append(",\"maxW\":").append(number(s.get(5)))
              .append(",\"researcherCount\":").append(number(s.get(6))).append("}")
              .append(",\"windowMetricDistributions\":");
          appendWindowMetricDistributions(out, df);
        } else if (relation.equals("components")) {
          Row s = df.agg(max("component_size"), sum(when(col("component_size").equalTo(1), 1).otherwise(0)), countDistinct("component_id"), countDistinct("researcher_id")).first();
          out.append(",\"componentSummary\":{\"largestSize\":").append(number(s.get(0))).append(",\"singletonRows\":").append(number(s.get(1)))
              .append(",\"componentCount\":").append(number(s.get(2))).append(",\"populationCount\":").append(number(s.get(3))).append("}");
          out.append(",\"windowComponentSummaries\":"); appendWindowComponentSummaries(out, df);
        } else if (relation.equals("communities")) {
          Row s = df.agg(countDistinct("community_id"), countDistinct("researcher_id")).first();
          out.append(",\"communitySummary\":{\"communityCount\":").append(number(s.get(0))).append(",\"populationCount\":").append(number(s.get(1))).append("}");
          out.append(",\"windowCommunitySummaries\":"); appendWindowCommunitySummary(out, df, frames.get("community-edges"));
        } else if (relation.equals("work-year-conflicts")) {
          Dataset<Row> worksForMissingYears = frames.get("works");
          if (worksForMissingYears != null && hasColumn(worksForMissingYears, "work_id") && hasColumn(worksForMissingYears, "year")) {
            long workDenominator = worksForMissingYears.select("work_id").dropDuplicates().count();
            long missingYearWorks = worksForMissingYears.filter(col("year").isNull()).select("work_id").dropDuplicates().count();
            out.append(",\"missingYearWorkSummary\":{\"missingYearWorkCount\":").append(missingYearWorks)
                .append(",\"workDenominator\":").append(workDenominator).append("}");
          } else {
            out.append(",\"missingYearWorkSummary\":null");
          }
        } else if (relation.equals("paths")) {
          out.append(",\"statusDistribution\":"); appendDistribution(out, df, "status");
        } else if (relation.equals("source-integrity-violations")) {
          out.append(",\"reasonDistribution\":"); appendReasonDistribution(out, df);
        } else if (relation.equals("nodes")) {
          out.append(",\"canonicalNodeCount\":").append(hasColumn(df, "node_id") ? df.select("node_id").dropDuplicates().count() : 0L);
        } else if (relation.equals("researchers")) {
          out.append(",\"profileCount\":").append(hasColumn(df, "researcher_id") ? df.select("researcher_id").dropDuplicates().count() : 0L);
        }
        out.append("}");
      }
      Dataset<Row> nodes = frames.get("nodes");
      if (nodes != null && hasColumn(nodes, "node_id") && hasColumn(nodes, "node_type"))
        semanticChecks.put("duplicateCanonicalNodes", nodes.count() - nodes.dropDuplicates("node_id", "node_type").count());
      Dataset<Row> researchers = frames.get("researchers");
      if (researchers != null && hasColumn(researchers, "researcher_id"))
        semanticChecks.put("invalidResearcherIds", researchers.filter(not(col("researcher_id").rlike("^researcher:[a-z][a-z0-9_-]{1,31}:.+"))).count());
      Dataset<Row> observations = frames.get("authorship-observations");
      semanticChecks.put("missingAuthorshipNativeWorkId", observations == null ? 1L : missingColumns(observations, "native_work_id") + nullCount(observations, "native_work_id"));
      Dataset<Row> workObservations = frames.get("work-observations");
      semanticChecks.put("missingWorkObservationNativeWorkId", workObservations == null ? 1L : missingColumns(workObservations, "native_work_id") + nullCount(workObservations, "native_work_id"));
      Dataset<Row> decisions = frames.get("resolution-decisions");
      long decisionFields = decisions == null ? 1L : missingColumns(decisions, "source_id", "target_id", "confidence", "features", "reason_codes", "provenance_ref");
      long invalidConfidence = decisions != null && hasColumn(decisions, "confidence") ? decisions.filter(col("confidence").lt(0).or(col("confidence").gt(1))).count() : 0L;
      semanticChecks.put("resolutionDecisionSchemaOrConfidence", decisionFields + invalidConfidence);
      Dataset<Row> edges = frames.get("edges");
      if (edges != null && hasColumn(edges, "researcher_a") && hasColumn(edges, "researcher_b")) {
        semanticChecks.put("nonCanonicalOrSelfEdges", edges.filter(col("researcher_a").geq(col("researcher_b"))).count());
        String[] key = hasColumn(edges, "window_label") ? new String[] {"researcher_a", "researcher_b", "window_label"} : new String[] {"researcher_a", "researcher_b"};
        semanticChecks.put("duplicateEdgesPerWindow", edges.count() - edges.dropDuplicates(key).count());
      }
      Dataset<Row> integrity = frames.get("source-integrity-violations");
      semanticChecks.put("unclassifiedIntegrityRows", integrity == null ? 1L : missingColumns(integrity, "reason") + nullCount(integrity, "reason"));
      Dataset<Row> works = frames.get("works");
      if (observations != null && works != null && hasColumn(observations, "work_id") && hasColumn(works, "work_id"))
        semanticChecks.put("orphanAuthorshipWorkReferences", observations.select("work_id").dropDuplicates().join(works.select("work_id").dropDuplicates(), "work_id", "left_anti").count());
      Dataset<Row> pairCandidates = frames.get("pair-candidates");
      if (pairCandidates != null && researchers != null && hasColumn(pairCandidates, "researcher_a") && hasColumn(pairCandidates, "researcher_b")) {
        Dataset<Row> ids = researchers.select(col("researcher_id").alias("id")).dropDuplicates();
        long orphanA = pairCandidates.select(col("researcher_a").alias("id")).dropDuplicates().join(ids, "id", "left_anti").count();
        long orphanB = pairCandidates.select(col("researcher_b").alias("id")).dropDuplicates().join(ids, "id", "left_anti").count();
        semanticChecks.put("orphanPairResearcherReferences", orphanA + orphanB);
      }
      Dataset<Row> metrics = frames.get("metrics");
      if (metrics != null && researchers != null && hasColumn(metrics, "window_label")) {
        long population = researchers.select("researcher_id").dropDuplicates().count();
        long missingCoverage = 0L;
        for (Row window : metrics.select("window_label").dropDuplicates().collectAsList()) {
          long observed = metrics.filter(col("window_label").equalTo(window.get(0))).select("researcher_id").dropDuplicates().count();
          missingCoverage += Math.max(0L, population - observed);
        }
        semanticChecks.put("missingResearcherWindowMetricCoverage", missingCoverage);
      }
      out.append("},\"semanticChecks\":{");
      boolean firstCheck = true;
      for (Map.Entry<String, Long> check : semanticChecks.entrySet()) {
        if (!firstCheck) out.append(","); firstCheck = false;
        out.append(quote(check.getKey())).append(":{\"observed\":true,\"violations\":").append(check.getValue()).append("}");
      }
      out.append("},\"manifestPresent\":").append(Files.exists(root.resolve("manifests/run.json")))
          .append(",\"manifestRelationsParsed\":").append(manifest.size())
          .append(",\"boundedJsonExport\":").append(jsonRoot == null && boundedJson == null ? "false" : "true")
          .append("}\n");
      if (boundedJson != null) {
        bounded.append("}\n"); Files.createDirectories(boundedJson.getParent()); Files.writeString(boundedJson, bounded.toString(), StandardCharsets.UTF_8);
      }
      if (loadManifestJson != null) {
        Dataset<Row> loadManifests = frames.get("load-manifests");
        if (loadManifests == null) throw new IllegalArgumentException("load-manifests relation is required for --load-manifest-json");
        long loadManifestRows = loadManifests.count();
        if (loadManifestRows > 1000) throw new IllegalArgumentException("load-manifests metadata export refused: " + loadManifestRows + " rows > 1000");
        List<String> rows = loadManifests.toJSON().collectAsList();
        StringBuilder metadata = new StringBuilder("{\"load-manifests\":[");
        for (int i = 0; i < rows.size(); i++) { if (i > 0) metadata.append(","); metadata.append(rows.get(i)); }
        metadata.append("]}\n");
        Files.createDirectories(loadManifestJson.getParent());
        Files.writeString(loadManifestJson, metadata.toString(), StandardCharsets.UTF_8);
      }
      Files.createDirectories(report.getParent());
      Files.writeString(report, out.toString(), StandardCharsets.UTF_8);
    } finally { spark.stop(); }
  }
}
