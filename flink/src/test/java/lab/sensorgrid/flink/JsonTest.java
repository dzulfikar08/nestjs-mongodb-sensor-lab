package lab.sensorgrid.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class JsonTest {
  private static Reading parse(String json) {
    return Json.parseReading(json.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void parsesWhatTheIngestPublishes() {
    // The shape of src/ingest/readings-publisher.ts's ReadingEvent.
    Reading r =
        parse(
            """
            {"id":"0581A3F2|1766300000|{}","tenantId":"6b28881c49225d5fa7e751a7",
             "deviceId":"0581A3F2","eep":"A5-09-04","room":"Floor 2","ts":1766300000123,
             "values":{"humidityPct":45.5,"co2Ppm":800,"temperatureC":22.1,"motion":true},
             "gatewayId":"gw-1","rssi":-60}
            """);
    assertThat(r).isNotNull();
    assertThat(r.room).isEqualTo("Floor 2");
    assertThat(r.ts).isEqualTo(1766300000123L);
    assertThat(r.numbers).containsEntry("co2Ppm", 800.0).containsEntry("temperatureC", 22.1);
    assertThat(r.flags).containsEntry("motion", true);
  }

  @Test
  void aMissingRoomIsNull() {
    Reading r =
        parse(
            """
            {"id":"x","tenantId":"t","deviceId":"d","eep":"D5-00-01","room":null,"ts":1,
             "values":{"closed":false}}
            """);
    assertThat(r.room).isNull();
  }

  @Test
  void skipsAnythingElse() {
    assertThat(parse("not json")).isNull();
    assertThat(parse("[]")).isNull();
    assertThat(parse("{\"id\":\"x\"}")).isNull();
    assertThat(Json.parseReading(null)).isNull();
  }

  @Test
  void writesResultsWithoutTheKafkaKey() {
    AlertEvent e = AlertEvent.of("door-open", Readings.door("D1", 1000, false), 61_000);
    String json = new String(Json.write(e), StandardCharsets.UTF_8);
    assertThat(json).contains("\"id\":\"D1|1000\"").contains("\"type\":\"door-open\"");
    assertThat(json).doesNotContain("kafkaKey");
  }
}
