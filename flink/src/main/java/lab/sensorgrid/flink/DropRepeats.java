package lab.sensorgrid.flink;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;

/**
 * Keeps the first reading per {@link Reading#id}, on a stream keyed by it. The readings
 * topic is at least once (the ingest republishes a batch it retries) and several
 * gateways hear one radio telegram: both give readings with the same id. One flag per
 * id, expired after {@code ttl} so the state stays bounded (readings per hour).
 */
public class DropRepeats extends RichFilterFunction<Reading> {
  private final Duration ttl;
  private transient ValueState<Boolean> seen;

  public DropRepeats(Duration ttl) {
    this.ttl = ttl;
  }

  @Override
  public void open(OpenContext ctx) {
    ValueStateDescriptor<Boolean> desc = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
    desc.enableTimeToLive(
        StateTtlConfig.newBuilder(ttl)
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build());
    seen = getRuntimeContext().getState(desc);
  }

  @Override
  public boolean filter(Reading r) throws Exception {
    if (seen.value() != null) return false;
    seen.update(true);
    return true;
  }
}
