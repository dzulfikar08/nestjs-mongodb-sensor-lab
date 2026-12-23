package lab.sensorgrid.flink;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Writes a result to one topic, keyed by {@link Keyed#kafkaKey()}: JSON, or Avro with a
 * schema registry, its schema registered under {@code <topic>-value} on the first record. A
 * refused schema or a registry that can't be asked fails the job (it restarts from its last
 * checkpoint and writes the results again).
 */
public class ResultRecords<T extends Keyed> implements KafkaRecordSerializationSchema<T> {
  private final String topic;
  private final SchemaRegistry.Factory registryFactory;
  private transient SchemaRegistry registry;
  private transient int schemaId = -1;

  /** JSON when the factory is null. */
  public ResultRecords(String topic, SchemaRegistry.Factory registryFactory) {
    this.topic = topic;
    this.registryFactory = registryFactory;
  }

  @Override
  public void open(
      SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
    if (registryFactory != null) registry = registryFactory.open();
    schemaId = -1;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(T value, KafkaSinkContext ctx, Long timestamp) {
    return new ProducerRecord<>(
        topic,
        null,
        timestamp,
        value.kafkaKey().getBytes(StandardCharsets.UTF_8),
        registry == null ? Json.write(value) : avro(value));
  }

  private byte[] avro(T value) {
    var record = value.avro();
    if (schemaId < 0) {
      try {
        schemaId = registry.register(topic + "-value", record.getSchema().toString());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return Avro.write(schemaId, record);
  }
}
