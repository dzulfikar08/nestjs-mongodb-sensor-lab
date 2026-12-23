package lab.sensorgrid.flink;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.avro.generic.GenericRecord;

/**
 * A door or window alert, written to sensorgrid.alerts. "door-open": open longer than
 * the threshold; "door-closed": the same alert ends. The NestJS side
 * (src/analytics/events.ts, AlertEvent) keeps one document per {@code id}.
 */
public class AlertEvent implements Keyed {
  public String id;
  public String type;
  public String tenantId;
  public String deviceId;
  public String room;
  public long openedAt;

  /** When it was raised (door-open) or closed (door-closed). */
  public long at;

  public AlertEvent() {}

  static AlertEvent of(String type, Reading opening, long at) {
    AlertEvent e = new AlertEvent();
    e.id = opening.deviceId + "|" + opening.ts;
    e.type = type;
    e.tenantId = opening.tenantId;
    e.deviceId = opening.deviceId;
    e.room = opening.room;
    e.openedAt = opening.ts;
    e.at = at;
    return e;
  }

  /** By device, like the readings: one device's alerts stay in order. */
  @Override
  @JsonIgnore
  public String kafkaKey() {
    return deviceId;
  }

  @Override
  @JsonIgnore
  public GenericRecord avro() {
    return Avro.record(this);
  }
}
