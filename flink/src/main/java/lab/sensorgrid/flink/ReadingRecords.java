package lab.sensorgrid.flink;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Parses sensorgrid.readings records. An invalid one is skipped: emitting nothing moves
 * past it, where throwing would fail the job on every restart.
 */
public class ReadingRecords implements KafkaRecordDeserializationSchema<Reading> {
  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Reading> out) {
    Reading r = Json.parseReading(record.value());
    if (r != null) out.collect(r);
  }

  @Override
  public TypeInformation<Reading> getProducedType() {
    return TypeInformation.of(Reading.class);
  }
}
