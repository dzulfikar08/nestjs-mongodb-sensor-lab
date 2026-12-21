package lab.sensorgrid.flink;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Per contact sensor (keyed by device): raises "door-open" when it has reported open for
 * longer than {@code threshold}, and "door-closed" when it reports closed after that.
 *
 * <p>Event time: the threshold is measured on the readings' own timestamps, and the
 * timer fires when the watermark passes openedAt + threshold. So a replay of last week's
 * readings raises last week's alerts, at the right times, and a late or reordered
 * reading doesn't fake one. The cost: with no new readings the watermark stands still,
 * and the timer waits (the source's idleness setting keeps quiet partitions from
 * holding it back).
 */
public class DoorOpenAlert extends KeyedProcessFunction<String, Reading, AlertEvent> {
  private final long thresholdMs;
  /** The reading that opened it; null while closed. */
  private transient ValueState<Reading> opening;
  /** Whether "door-open" went out for the current opening. */
  private transient ValueState<Boolean> raised;

  public DoorOpenAlert(Duration threshold) {
    this.thresholdMs = threshold.toMillis();
  }

  @Override
  public void open(OpenContext ctx) {
    opening =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("opening", TypeInformation.of(Reading.class)));
    raised = getRuntimeContext().getState(new ValueStateDescriptor<>("raised", Types.BOOLEAN));
  }

  @Override
  public void processElement(Reading r, Context ctx, Collector<AlertEvent> out) throws Exception {
    Boolean closed = r.flags.get("closed");
    if (closed == null) return;
    Reading o = opening.value();
    if (!closed) {
      if (o == null) {
        opening.update(r);
        ctx.timerService().registerEventTimeTimer(r.ts + thresholdMs);
      }
      return;
    }
    // Closed. A reading older than the opening is out of order: it says nothing now.
    if (o == null || r.ts < o.ts) return;
    if (raised.value() != null) out.collect(AlertEvent.of("door-closed", o, r.ts));
    ctx.timerService().deleteEventTimeTimer(o.ts + thresholdMs);
    opening.clear();
    raised.clear();
  }

  @Override
  public void onTimer(long ts, OnTimerContext ctx, Collector<AlertEvent> out) throws Exception {
    Reading o = opening.value();
    if (o == null || o.ts + thresholdMs != ts || raised.value() != null) return;
    raised.update(true);
    out.collect(AlertEvent.of("door-open", o, ts));
  }
}
