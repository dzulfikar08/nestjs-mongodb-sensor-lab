package lab.sensorgrid.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * sensorgrid.readings -> drop repeats -> per-room window stats (sensorgrid.room-stats)
 * and doors left open (sensorgrid.alerts). Settings: {@link JobConfig}. Checkpointing
 * and state storage come from the Flink configuration (compose and k8s set them).
 *
 * <p>Delivery: Flink's state is exactly once (checkpoints), the Kafka sinks are at least
 * once: after a failure the job replays from its last checkpoint and may write a result
 * again. The results have ids and the consumer upserts by them, so a repeat changes
 * nothing. Exactly-once sinks would need Kafka transactions and read_committed
 * consumers, with results visible only after each checkpoint.
 */
public final class SensorgridJob {
  static final OutputTag<Reading> LATE = new OutputTag<>("late-readings") {};

  public static void main(String[] args) throws Exception {
    JobConfig cfg = JobConfig.fromEnv(System.getenv());
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    build(env, cfg);
    env.execute("sensorgrid");
  }

  static void build(StreamExecutionEnvironment env, JobConfig cfg) {
    KafkaSource<Reading> source =
        KafkaSource.<Reading>builder()
            .setBootstrapServers(cfg.brokers())
            .setTopics(cfg.readingsTopic())
            .setGroupId(cfg.groupId())
            .setProperties(cfg.kafkaProperties())
            // After a restart without a checkpoint: where the group got to, else the oldest.
            // (With a checkpoint, its offsets win.)
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setDeserializer(new ReadingRecords(cfg.schemaRegistry()))
            .build();

    // Watermarks per Kafka partition, inside the source: event time is the gateway's
    // timestamp, readings may be up to outOfOrderness late, and a partition with no
    // traffic for `idleness` stops holding the watermark back.
    WatermarkStrategy<Reading> watermarks =
        WatermarkStrategy.<Reading>forBoundedOutOfOrderness(cfg.outOfOrderness())
            .withTimestampAssigner((r, kafkaTs) -> r.ts)
            .withIdleness(cfg.idleness());

    DataStream<Reading> readings =
        env.fromSource(source, watermarks, "readings")
            .uid("readings-source")
            .keyBy(r -> r.id)
            .filter(new DropRepeats(cfg.dedupeTtl()))
            .uid("drop-repeats")
            .name("drop repeats");

    SingleOutputStreamOperator<RoomStats> stats =
        readings
            .filter(r -> r.room != null)
            .name("has a room")
            .keyBy(r -> r.tenantId + "|" + r.room)
            .window(TumblingEventTimeWindows.of(cfg.window()))
            .sideOutputLateData(LATE)
            .aggregate(new RoomStatsAggregate(), new RoomStatsWindow())
            .uid("room-stats")
            .name("room stats");
    stats.sinkTo(sink(cfg, cfg.roomStatsTopic())).uid("room-stats-sink").name("to room-stats");

    // Readings that arrive after their window closed: counted (metric lateReadings), not
    // added. A real deployment would alert on a rising count.
    stats.getSideOutput(LATE).map(new CountLate()).name("count late").sinkTo(new DiscardingSink<>());

    readings
        .filter(r -> "D5-00-01".equals(r.eep))
        .name("contact sensors")
        .keyBy(r -> r.deviceId)
        .process(new DoorOpenAlert(cfg.doorOpenAlert()))
        .uid("door-open-alert")
        .name("door open too long")
        .sinkTo(sink(cfg, cfg.alertsTopic()))
        .uid("alerts-sink")
        .name("to alerts");
  }

  static <T extends Keyed> KafkaSink<T> sink(JobConfig cfg, String topic) {
    return KafkaSink.<T>builder()
        .setBootstrapServers(cfg.brokers())
        .setKafkaProducerConfig(cfg.kafkaProperties())
        .setRecordSerializer(new ResultRecords<T>(topic, cfg.schemaRegistry()))
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  static class CountLate extends RichMapFunction<Reading, Reading> {
    private transient Counter late;

    @Override
    public void open(OpenContext ctx) {
      late = getRuntimeContext().getMetricGroup().counter("lateReadings");
    }

    @Override
    public Reading map(Reading r) {
      late.inc();
      return r;
    }
  }
}
