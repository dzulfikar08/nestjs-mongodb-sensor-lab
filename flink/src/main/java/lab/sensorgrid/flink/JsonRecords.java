package lab.sensorgrid.flink;

import java.nio.charset.StandardCharsets;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Writes a result as JSON to one topic, keyed by {@link Keyed#kafkaKey()}. */
public class JsonRecords<T extends Keyed> implements KafkaRecordSerializationSchema<T> {
  private final String topic;

  public JsonRecords(String topic) {
    this.topic = topic;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(T value, KafkaSinkContext ctx, Long timestamp) {
    return new ProducerRecord<>(
        topic,
        null,
        timestamp,
        value.kafkaKey().getBytes(StandardCharsets.UTF_8),
        Json.write(value));
  }
}
