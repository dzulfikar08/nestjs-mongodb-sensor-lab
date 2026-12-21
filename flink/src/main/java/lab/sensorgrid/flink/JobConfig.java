package lab.sensorgrid.flink;

import java.io.Serializable;
import java.time.Duration;
import java.util.Map;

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
    Duration dedupeTtl)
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
        seconds(env, "DEDUPE_TTL_SECONDS", 3600));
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
