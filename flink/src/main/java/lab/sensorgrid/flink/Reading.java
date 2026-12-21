package lab.sensorgrid.flink;

import java.util.HashMap;
import java.util.Map;

/**
 * A decoded reading from sensorgrid.readings, as the NestJS ingest publishes it
 * (src/ingest/readings-publisher.ts, ReadingEvent). A Flink POJO: public fields and a
 * no-argument constructor, so Flink serializes it without Kryo for the plain fields.
 */
public class Reading {
  /** Dedupe key: device + time slot + values. Copies of one telegram share it. */
  public String id;

  public String tenantId;
  public String deviceId;
  public String eep;

  /** The device's location; null when it has none. */
  public String room;

  /** Epoch ms at the gateway: the event time. */
  public long ts;

  public Map<String, Double> numbers = new HashMap<>();
  public Map<String, Boolean> flags = new HashMap<>();

  public Reading() {}

  @Override
  public String toString() {
    return "Reading{" + deviceId + " @" + ts + " " + numbers + " " + flags + "}";
  }
}
