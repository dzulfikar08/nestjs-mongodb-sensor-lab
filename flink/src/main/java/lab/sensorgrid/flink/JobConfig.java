package lab.sensorgrid.flink;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/** The job's settings, from environment variables (same names as the NestJS side). */
public record JobConfig(
    String brokers,
    String readingsTopic,
    String roomStatsTopic,
    String alertsTopic,
    String groupId,
    Duration window,
    Duration doorOpenAlert,
    Duration outOfOrderness,
    Duration idleness,
    Duration dedupeTtl,
    Map<String, String> kafkaSecurity,
    HttpSchemaRegistry.Settings schemaRegistry)
    implements Serializable {

  public static JobConfig fromEnv(Map<String, String> env) {
    String brokers = env.get("KAFKA_BROKERS");
    if (brokers == null || brokers.isBlank())
      throw new IllegalArgumentException("KAFKA_BROKERS must be set");
    return new JobConfig(
        brokers,
        env.getOrDefault("KAFKA_READINGS_TOPIC", "sensorgrid.readings"),
        env.getOrDefault("KAFKA_ROOM_STATS_TOPIC", "sensorgrid.room-stats"),
        env.getOrDefault("KAFKA_ALERTS_TOPIC", "sensorgrid.alerts"),
        env.getOrDefault("FLINK_GROUP_ID", "sensorgrid-flink"),
        seconds(env, "ROOM_STATS_WINDOW_SECONDS", 300),
        seconds(env, "DOOR_OPEN_ALERT_SECONDS", 600),
        seconds(env, "OUT_OF_ORDERNESS_SECONDS", 30),
        seconds(env, "IDLENESS_SECONDS", 60),
        seconds(env, "DEDUPE_TTL_SECONDS", 3600),
        kafkaSecurity(env),
        schemaRegistry(env));
  }

  /**
   * SCHEMA_REGISTRY_URL turns on Avro for the readings, room stats and alerts (null: JSON,
   * as in docker compose), with SCHEMA_REGISTRY_USERNAME and SCHEMA_REGISTRY_CA_FILE as on
   * the NestJS side. SCHEMA_REGISTRY_PASSWORD is checked here but read where the client
   * runs, so it isn't in the job graph either.
   */
  static HttpSchemaRegistry.Settings schemaRegistry(Map<String, String> env) {
    String url = blankToNull(env.get("SCHEMA_REGISTRY_URL"));
    if (url == null) return null;
    String user = blankToNull(env.get("SCHEMA_REGISTRY_USERNAME"));
    if (user != null && blankToNull(env.get("SCHEMA_REGISTRY_PASSWORD")) == null)
      throw new IllegalArgumentException("SCHEMA_REGISTRY_USERNAME needs SCHEMA_REGISTRY_PASSWORD");
    return new HttpSchemaRegistry.Settings(
        url, user, blankToNull(env.get("SCHEMA_REGISTRY_CA_FILE")));
  }

  /** Kafka client properties for TLS and SASL (empty: plaintext, as in docker compose). */
  public Properties kafkaProperties() {
    Properties p = new Properties();
    p.putAll(kafkaSecurity);
    return p;
  }

  /**
   * TLS and SASL from the same variables as the NestJS side (src/config/kafka.config.ts):
   * KAFKA_TLS / KAFKA_TLS_CA_FILE, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD and
   * KAFKA_SASL_MECHANISM. The password itself never goes in here: these properties are part
   * of the job graph, which Flink keeps in its HA store. The JAAS line refers to the
   * variable instead, and each Kafka client (the source's enumerator on the JobManager, the
   * readers and writers on the TaskManagers) reads it from its own pod's environment
   * through Kafka's EnvVarConfigProvider.
   */
  static Map<String, String> kafkaSecurity(Map<String, String> env) {
    Map<String, String> p = new HashMap<>();
    String ca = blankToNull(env.get("KAFKA_TLS_CA_FILE"));
    boolean tls = ca != null || "1".equals(env.get("KAFKA_TLS")) || "true".equals(env.get("KAFKA_TLS"));
    String user = blankToNull(env.get("KAFKA_SASL_USERNAME"));
    if (user != null) {
      if (blankToNull(env.get("KAFKA_SASL_PASSWORD")) == null)
        throw new IllegalArgumentException("KAFKA_SASL_USERNAME needs KAFKA_SASL_PASSWORD");
      if (user.contains("\"") || user.contains("\\"))
        throw new IllegalArgumentException("KAFKA_SASL_USERNAME can't contain quotes");
      String mechanism = env.getOrDefault("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512");
      String module =
          switch (mechanism) {
            case "SCRAM-SHA-512", "SCRAM-SHA-256" ->
                "org.apache.kafka.common.security.scram.ScramLoginModule";
            case "PLAIN" -> "org.apache.kafka.common.security.plain.PlainLoginModule";
            default ->
                throw new IllegalArgumentException(
                    "KAFKA_SASL_MECHANISM must be SCRAM-SHA-512, SCRAM-SHA-256 or PLAIN, got "
                        + mechanism);
          };
      p.put("security.protocol", tls ? "SASL_SSL" : "SASL_PLAINTEXT");
      p.put("sasl.mechanism", mechanism);
      p.put(
          "sasl.jaas.config",
          module
              + " required username=\""
              + user
              + "\" password=\"${env:KAFKA_SASL_PASSWORD}\";");
      p.put("config.providers", "env");
      p.put(
          "config.providers.env.class",
          "org.apache.kafka.common.config.provider.EnvVarConfigProvider");
    } else if (tls) {
      p.put("security.protocol", "SSL");
    }
    if (ca != null) {
      p.put("ssl.truststore.type", "PEM");
      p.put("ssl.truststore.location", ca);
    }
    return p;
  }

  private static String blankToNull(String v) {
    return v == null || v.isBlank() ? null : v.trim();
  }

  private static Duration seconds(Map<String, String> env, String name, long fallback) {
    String v = env.get(name);
    if (v == null || v.isBlank()) return Duration.ofSeconds(fallback);
    long n;
    try {
      n = Long.parseLong(v.trim());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name + " must be a whole number of seconds, got " + v);
    }
    if (n < 1) throw new IllegalArgumentException(name + " must be at least 1, got " + v);
    return Duration.ofSeconds(n);
  }
}
