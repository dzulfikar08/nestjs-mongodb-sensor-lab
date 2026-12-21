package lab.sensorgrid.flink;

/** An output record and its Kafka key. */
public interface Keyed {
  String kafkaKey();
}
