package lab.sensorgrid.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class JobConfigTest {
  private static Properties props(Map<String, String> env) {
    return JobConfig.fromEnv(env).kafkaProperties();
  }

  @Test
  void plaintextWithoutSecuritySettings() {
    // docker compose and the benchmarks: no TLS, no SASL.
    assertThat(props(Map.of("KAFKA_BROKERS", "kafka:9092"))).isEmpty();
  }

  @Test
  void scramOverTlsWithoutThePasswordInTheJobGraph() {
    Properties p =
        props(
            Map.of(
                "KAFKA_BROKERS", "kafka:9092",
                "KAFKA_TLS_CA_FILE", "/etc/kafka-ca/ca.crt",
                "KAFKA_SASL_USERNAME", "flink",
                "KAFKA_SASL_PASSWORD", "s3cret"));
    assertThat(p.getProperty("security.protocol")).isEqualTo("SASL_SSL");
    assertThat(p.getProperty("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
    assertThat(p.getProperty("ssl.truststore.type")).isEqualTo("PEM");
    assertThat(p.getProperty("ssl.truststore.location")).isEqualTo("/etc/kafka-ca/ca.crt");
    assertThat(p.getProperty("sasl.jaas.config"))
        .contains("username=\"flink\"")
        .contains("password=\"${env:KAFKA_SASL_PASSWORD}\"");
    assertThat(p.getProperty("config.providers.env.class"))
        .isEqualTo("org.apache.kafka.common.config.provider.EnvVarConfigProvider");
    // Nothing that is serialized with the job holds the password.
    assertThat(p.values()).noneMatch(v -> v.toString().contains("s3cret"));
  }

  @Test
  void tlsAloneIsSsl() {
    Properties p = props(Map.of("KAFKA_BROKERS", "k:9092", "KAFKA_TLS", "1"));
    assertThat(p.getProperty("security.protocol")).isEqualTo("SSL");
    assertThat(p.getProperty("ssl.truststore.location")).isNull();
  }

  @Test
  void rejectsAUserWithoutAPasswordOrAnUnknownMechanism() {
    assertThatThrownBy(() -> props(Map.of("KAFKA_BROKERS", "k:9092", "KAFKA_SASL_USERNAME", "u")))
        .hasMessageContaining("KAFKA_SASL_PASSWORD");
    assertThatThrownBy(
            () ->
                props(
                    Map.of(
                        "KAFKA_BROKERS", "k:9092",
                        "KAFKA_SASL_USERNAME", "u",
                        "KAFKA_SASL_PASSWORD", "p",
                        "KAFKA_SASL_MECHANISM", "GSSAPI")))
        .hasMessageContaining("KAFKA_SASL_MECHANISM");
  }
}
