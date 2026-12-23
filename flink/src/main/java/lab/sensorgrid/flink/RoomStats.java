package lab.sensorgrid.flink;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.avro.generic.GenericRecord;
import java.util.Map;
import java.util.TreeMap;

/**
 * One room's readings over one window, written to sensorgrid.room-stats. The NestJS
 * side (src/analytics/events.ts, RoomStatsEvent) stores it under {@code id}, so a
 * repeat overwrites it.
 */
public class RoomStats implements Keyed {
  public String id;
  public String tenantId;
  public String room;
  public long windowStart;
  public long windowEnd;
  public long readings;
  public int devices;
  public Map<String, FieldStats> fields = new TreeMap<>();
  public Map<String, FlagStats> flags = new TreeMap<>();

  public static class FieldStats {
    public double avg;
    public double min;
    public double max;
    public long count;
  }

  public static class FlagStats {
    /** Share of readings where it was true, 0..1. */
    public double share;

    public long count;
  }

  @Override
  @JsonIgnore
  public String kafkaKey() {
    return tenantId + "|" + room;
  }

  @Override
  @JsonIgnore
  public GenericRecord avro() {
    return Avro.record(this);
  }
}
