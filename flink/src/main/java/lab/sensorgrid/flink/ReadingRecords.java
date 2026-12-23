package lab.sensorgrid.flink;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Parses sensorgrid.readings records: JSON, or Avro with a schema registry. An invalid one
 * is skipped: emitting nothing moves past it, where throwing would fail the job on every
 * restart. A registry that can't be asked does throw, so the job restarts and reads the
 * record again instead of losing it.
 */
public class ReadingRecords implements KafkaRecordDeserializationSchema<Reading> {
  private final SchemaRegistry.Factory registryFactory;
  private transient SchemaRegistry registry;
  private transient Map<Integer, Schema> writers;

  /** JSON when the factory is null. */
  public ReadingRecords(SchemaRegistry.Factory registryFactory) {
    this.registryFactory = registryFactory;
  }

  @Override
  public void open(DeserializationSchema.InitializationContext context) {
    if (registryFactory != null) {
      registry = registryFactory.open();
      writers = new HashMap<>();
    }
  }

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Reading> out)
      throws IOException {
    Reading r = registry == null ? Json.parseReading(record.value()) : avro(record.value());
    if (r != null) out.collect(r);
  }

  // JSON (a first byte of '{', which the wire format never starts with) is read too, so a
  // job that switches to the registry loses nothing written before.
  private Reading avro(byte[] data) throws IOException {
    if (data != null && data.length > 0 && data[0] == '{') return Json.parseReading(data);
    int id = Avro.schemaId(data);
    if (id < 0) return null;
    Schema writer = writers.get(id);
    if (writer == null && !writers.containsKey(id)) {
      String text = registry.schema(id);
      try {
        writer = text == null ? null : new Schema.Parser().parse(text);
      } catch (SchemaParseException e) {
        writer = null;
      }
      writers.put(id, writer);
    }
    if (writer == null) return null;
    var g = Avro.read(data, writer, Avro.READING);
    return g == null ? null : Avro.reading(g);
  }

  @Override
  public TypeInformation<Reading> getProducedType() {
    return TypeInformation.of(Reading.class);
  }
}
