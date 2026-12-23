package lab.sensorgrid.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AvroTest {
  /** In memory: ids from 1, one per distinct schema. */
  static final class FakeRegistry implements SchemaRegistry {
    static final FakeRegistry INSTANCE = new FakeRegistry();
    final Map<Integer, String> byId = new HashMap<>();
    final List<String> registered = new ArrayList<>();
    boolean down;

    @Override
    public int register(String subject, String schema) throws IOException {
      if (down) throw new IOException("registry down");
      registered.add(subject);
      for (var e : byId.entrySet()) if (e.getValue().equals(schema)) return e.getKey();
      byId.put(byId.size() + 1, schema);
      return byId.size();
    }

    @Override
    public String schema(int id) throws IOException {
      if (down) throw new IOException("registry down");
      return byId.get(id);
    }
  }

  private static final SchemaRegistry.Factory FAKE = () -> FakeRegistry.INSTANCE;

  @BeforeEach
  void reset() {
    FakeRegistry.INSTANCE.byId.clear();
    FakeRegistry.INSTANCE.registered.clear();
    FakeRegistry.INSTANCE.down = false;
  }

  /** A reading as the ingest writes it (schemas/reading.avsc), with the given schema. */
  private static byte[] ingestReading(Schema schema, String room) throws IOException {
    GenericRecord g = new GenericData.Record(schema);
    g.put("id", "0581A3F2|1|x");
    g.put("tenantId", Readings.TENANT);
    g.put("deviceId", "0581A3F2");
    g.put("eep", "A5-09-04");
    g.put("room", room);
    g.put("ts", 1766300000123L);
    Map<String, Object> values = new HashMap<>();
    values.put("temperatureC", 22.1);
    values.put("motion", true);
    g.put("values", values);
    if (schema.getField("battery") != null) g.put("battery", 2.9);
    int id = FakeRegistry.INSTANCE.register("sensorgrid.readings-value", schema.toString());
    return Avro.write(id, g);
  }

  private static List<Reading> read(byte[] value) throws IOException {
    ReadingRecords records = new ReadingRecords(FAKE);
    records.open(null);
    List<Reading> out = new ArrayList<>();
    records.deserialize(
        new ConsumerRecord<>("sensorgrid.readings", 0, 0L, null, value), new ListCollector<>(out));
    return out;
  }

  @Test
  void readsWhatTheIngestWrites() throws IOException {
    List<Reading> out = read(ingestReading(Avro.READING, "Floor 2"));
    assertThat(out).hasSize(1);
    Reading r = out.get(0);
    assertThat(r.id).isEqualTo("0581A3F2|1|x");
    assertThat(r.room).isEqualTo("Floor 2");
    assertThat(r.ts).isEqualTo(1766300000123L);
    assertThat(r.numbers).containsExactly(Map.entry("temperatureC", 22.1));
    assertThat(r.flags).containsExactly(Map.entry("motion", true));
    assertThat(read(ingestReading(Avro.READING, null)).get(0).room).isNull();
  }

  @Test
  void readsANewerWritersSchema() throws IOException {
    // A field the job doesn't know yet (with a default, as BACKWARD compatibility needs).
    Schema newer =
        new Schema.Parser()
            .parse(
                Avro.READING
                    .toString()
                    .replace(
                        "{\"name\":\"rssi\"",
                        "{\"name\":\"battery\",\"type\":\"double\",\"default\":0},{\"name\":\"rssi\""));
    assertThat(newer.getField("battery")).isNotNull();
    assertThat(read(ingestReading(newer, "Lab")).get(0).room).isEqualTo("Lab");
  }

  @Test
  void skipsWhatItCantRead() throws IOException {
    assertThat(read("{\"id\":\"x\"}".getBytes(StandardCharsets.UTF_8))).isEmpty();
    assertThat(read(new byte[] {0, 0, 0, 0, 42, 1, 2})).isEmpty(); // unknown id
    byte[] ok = ingestReading(Avro.READING, "Lab");
    assertThat(read(java.util.Arrays.copyOf(ok, 12))).isEmpty(); // cut short
    assertThat(read(null)).isEmpty();
    // A schema that isn't a reading at all.
    Schema other = SchemaBuilder.record("Other").fields().requiredInt("n").endRecord();
    GenericRecord g = new GenericData.Record(other);
    g.put("n", 1);
    assertThat(read(Avro.write(FakeRegistry.INSTANCE.register("x", other.toString()), g)))
        .isEmpty();
  }

  @Test
  void stillReadsJsonFromBeforeTheSwitch() throws IOException {
    List<Reading> out =
        read(
            ("{\"id\":\"x\",\"tenantId\":\"t\",\"deviceId\":\"d\",\"eep\":\"A5-09-04\","
                    + "\"room\":\"Lab\",\"ts\":1,\"values\":{\"temperatureC\":20}}")
                .getBytes(StandardCharsets.UTF_8));
    assertThat(out).hasSize(1);
    assertThat(out.get(0).numbers).containsEntry("temperatureC", 20.0);
  }

  @Test
  void failsWhileTheRegistryIsDown() throws IOException {
    byte[] data = ingestReading(Avro.READING, "Lab");
    FakeRegistry.INSTANCE.down = true;
    assertThatThrownBy(() -> read(data)).isInstanceOf(IOException.class);
    FakeRegistry.INSTANCE.down = false;
    assertThat(read(data)).hasSize(1);
  }

  @Test
  void writesResultsUnderTheTopicsSubject() {
    RoomStats s = new RoomStats();
    s.id = Readings.TENANT + "|Floor 1|0";
    s.tenantId = Readings.TENANT;
    s.room = "Floor 1";
    s.windowEnd = 300_000;
    s.readings = 3;
    s.devices = 2;
    RoomStats.FieldStats f = new RoomStats.FieldStats();
    f.avg = 21;
    f.min = 20;
    f.max = 22;
    f.count = 3;
    s.fields.put("temperatureC", f);
    RoomStats.FlagStats fl = new RoomStats.FlagStats();
    fl.share = 0.5;
    fl.count = 2;
    s.flags.put("motion", fl);

    ResultRecords<RoomStats> records = new ResultRecords<>("sensorgrid.room-stats", FAKE);
    records.open(null, null);
    byte[] value = records.serialize(s, null, 1L).value();
    records.serialize(s, null, 2L);
    assertThat(FakeRegistry.INSTANCE.registered).containsExactly("sensorgrid.room-stats-value");

    GenericRecord g = Avro.read(value, Avro.ROOM_STATS, Avro.ROOM_STATS);
    assertThat(Avro.schemaId(value)).isEqualTo(1);
    assertThat(g.get("room").toString()).isEqualTo("Floor 1");
    assertThat(g.get("readings")).isEqualTo(3L);
    GenericRecord temp =
        (GenericRecord) ((Map<?, ?>) g.get("fields")).get(new org.apache.avro.util.Utf8("temperatureC"));
    assertThat(temp.get("avg")).isEqualTo(21.0);
    GenericRecord motion =
        (GenericRecord) ((Map<?, ?>) g.get("flags")).get(new org.apache.avro.util.Utf8("motion"));
    assertThat(motion.get("share")).isEqualTo(0.5);

    AlertEvent e = AlertEvent.of("door-open", Readings.door("D1", 1000, false), 61_000);
    ResultRecords<AlertEvent> alerts = new ResultRecords<>("sensorgrid.alerts", FAKE);
    alerts.open(null, null);
    GenericRecord a = Avro.read(alerts.serialize(e, null, 1L).value(), Avro.ALERT, Avro.ALERT);
    assertThat(a.get("id").toString()).isEqualTo("D1|1000");
    assertThat(a.get("type").toString()).isEqualTo("door-open");
    assertThat(a.get("room").toString()).isEqualTo("Floor 1");
  }

  @Test
  void jsonWithoutARegistry() {
    AlertEvent e = AlertEvent.of("door-open", Readings.door("D1", 1000, false), 61_000);
    ResultRecords<AlertEvent> records = new ResultRecords<>("t", null);
    records.open(null, null);
    String json = new String(records.serialize(e, null, 1L).value(), StandardCharsets.UTF_8);
    assertThat(json).contains("\"id\":\"D1|1000\"").doesNotContain("avro").doesNotContain("kafkaKey");
  }
}
