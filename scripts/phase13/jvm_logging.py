"""Fixed JVM logger settings shared by bounded Phase 13 local probes."""

# Public SLF4J SimpleLogger system properties. Keep these as the single
# authoritative setting set so the operational runner and behavior probe can
# pass identical values to JVMs without environment-dependent overrides.
SLF4J_SIMPLE_JVM_PROPERTIES = (
    "-Dorg.slf4j.simpleLogger.defaultLogLevel=info",
    "-Dorg.slf4j.simpleLogger.log.org.apache.spark=warn",
    "-Dorg.slf4j.simpleLogger.log.org.apache.hadoop=warn",
    "-Dorg.slf4j.simpleLogger.log.org.sparkproject.jetty=warn",
)


def slf4j_simple_java_tool_options() -> str:
    """Return the fixed JVM option string for inherited forked JVMs."""
    return " ".join(SLF4J_SIMPLE_JVM_PROPERTIES)
