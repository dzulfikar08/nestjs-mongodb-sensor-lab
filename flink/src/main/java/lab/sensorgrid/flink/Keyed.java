package lab.sensorgrid.flink;

import org.apache.avro.generic.GenericRecord;

/** An output record, its Kafka key, and its Avro form (schemas/). */
public interface Keyed {
  String kafkaKey();

  GenericRecord avro();
}
