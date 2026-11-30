import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;

// SYNTHETIC fixture: category routing only; no Spark/Hadoop application runs.
public final class ScholarChainSyntheticLoggingProbe {
  public static void main(String[] args) {
    if (args.length != 5) throw new IllegalArgumentException("expected five runtime jar paths");
    for (String jar : args) {
      try {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(Path.of(jar)));
        StringBuilder hex = new StringBuilder();
        for (byte b : hash) hex.append(String.format("%02x", b));
        System.out.println("PROBE_JAR_SHA256=" + Path.of(jar).getFileName() + ":" + hex);
      } catch (Exception e) { throw new IllegalStateException("cannot hash runtime jar " + jar, e); }
    }
    String factory = LoggerFactory.getILoggerFactory().getClass().getName();
    System.out.println("PROBE_SLF4J_FACTORY=" + factory);
    if (!"org.slf4j.simple.SimpleLoggerFactory".equals(factory)) {
      throw new IllegalStateException("unexpected SLF4J factory: " + factory);
    }
    org.slf4j.Logger slf4jSpark = LoggerFactory.getLogger("org.apache.spark.synthetic.Slf4jLoggingProbe");
    org.slf4j.Logger slf4jHadoop = LoggerFactory.getLogger("org.apache.hadoop.synthetic.Slf4jLoggingProbe");
    slf4jSpark.info("PROBE_SLF4J_SPARK_INFO");
    slf4jSpark.warn("PROBE_SLF4J_SPARK_WARN");
    slf4jSpark.error("PROBE_SLF4J_SPARK_ERROR");
    slf4jHadoop.info("PROBE_SLF4J_HADOOP_INFO");
    slf4jHadoop.warn("PROBE_SLF4J_HADOOP_WARN");
    LoggerFactory.getLogger("edu.uic.scholarchain.synthetic.Slf4jLoggingProbe").info("PROBE_SLF4J_APP_INFO");

    Logger spark = LogManager.getLogger("org.apache.spark.synthetic.LoggingProbe");
    Logger hadoop = LogManager.getLogger("org.apache.hadoop.synthetic.LoggingProbe");
    Logger app = LogManager.getLogger("edu.uic.scholarchain.synthetic.LoggingProbe");
    spark.info("PROBE_SPARK_INFO");
    spark.warn("PROBE_SPARK_WARN");
    spark.error("PROBE_SPARK_ERROR");
    hadoop.info("PROBE_HADOOP_INFO");
    hadoop.warn("PROBE_HADOOP_WARN");
    app.info("PROBE_APP_INFO");
  }
}
