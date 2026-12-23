package lab.sensorgrid.flink;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/**
 * Avro for the topics between the job and the NestJS app, with the schemas in schemas/ at
 * the repository root (packaged into the jar). The wire format is the schema registry's: a
 * zero byte, the schema id (4 bytes, big endian), then the Avro binary.
 */
public final class Avro {
  public static final Schema READING = load("reading.avsc");
  public static final Schema ROOM_STATS = load("room-stats.avsc");
  public static final Schema ALERT = load("alert.avsc");

  private Avro() {}

  private static Schema load(String name) {
    try (InputStream in = Avro.class.getResourceAsStream("/schemas/" + name)) {
      if (in == null) throw new IllegalStateException("schemas/" + name + " is not packaged");
      return new Schema.Parser().parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The schema id of a message in the wire format, or -1 if it isn't in it. */
  static int schemaId(byte[] data) {
    if (data == null || data.length < 5 || data[0] != 0) return -1;
    return ByteBuffer.wrap(data, 1, 4).getInt();
  }

  /**
   * Reads with the job's own schema whatever version the writer used (Avro schema
   * resolution). Null if the bytes don't match the writer's schema.
   */
  static GenericRecord read(byte[] data, Schema writer, Schema reader) {
    try {
      return new GenericDatumReader<GenericRecord>(writer, reader)
          .read(null, DecoderFactory.get().binaryDecoder(data, 5, data.length - 5, null));
    } catch (IOException | AvroRuntimeException | IndexOutOfBoundsException e) {
      return null;
    }
  }

  static byte[] write(int schemaId, GenericRecord record) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.writeBytes(ByteBuffer.allocate(4).putInt(schemaId).array());
    BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
    try {
      new GenericDatumWriter<GenericRecord>(record.getSchema()).write(record, enc);
      enc.flush();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }

  static Reading reading(GenericRecord g) {
    Reading r = new Reading();
    r.id = g.get("id").toString();
    r.tenantId = g.get("tenantId").toString();
    r.deviceId = g.get("deviceId").toString();
    r.eep = g.get("eep").toString();
    Object room = g.get("room");
    r.room = room == null ? null : room.toString();
    r.ts = (Long) g.get("ts");
    for (Map.Entry<?, ?> v : ((Map<?, ?>) g.get("values")).entrySet()) {
      if (v.getValue() instanceof Boolean b) r.flags.put(v.getKey().toString(), b);
      else if (v.getValue() instanceof Number n) r.numbers.put(v.getKey().toString(), n.doubleValue());
    }
    return r;
  }

  static GenericRecord record(RoomStats s) {
    GenericRecord g = new GenericData.Record(ROOM_STATS);
    g.put("id", s.id);
    g.put("tenantId", s.tenantId);
    g.put("room", s.room);
    g.put("windowStart", s.windowStart);
    g.put("windowEnd", s.windowEnd);
    g.put("readings", s.readings);
    g.put("devices", s.devices);
    Schema fieldStats = ROOM_STATS.getField("fields").schema().getValueType();
    Map<String, GenericRecord> fields = new java.util.TreeMap<>();
    s.fields.forEach(
        (k, f) -> {
          GenericRecord r = new GenericData.Record(fieldStats);
          r.put("avg", f.avg);
          r.put("min", f.min);
          r.put("max", f.max);
          r.put("count", f.count);
          fields.put(k, r);
        });
    g.put("fields", fields);
    Schema flagStats = ROOM_STATS.getField("flags").schema().getValueType();
    Map<String, GenericRecord> flags = new java.util.TreeMap<>();
    s.flags.forEach(
        (k, f) -> {
          GenericRecord r = new GenericData.Record(flagStats);
          r.put("share", f.share);
          r.put("count", f.count);
          flags.put(k, r);
        });
    g.put("flags", flags);
    return g;
  }

  static GenericRecord record(AlertEvent e) {
    GenericRecord g = new GenericData.Record(ALERT);
    g.put("id", e.id);
    g.put("type", e.type);
    g.put("tenantId", e.tenantId);
    g.put("deviceId", e.deviceId);
    g.put("room", e.room);
    g.put("openedAt", e.openedAt);
    g.put("at", e.at);
    return g;
  }
}
