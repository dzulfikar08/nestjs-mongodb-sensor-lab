package lab.sensorgrid.flink;

import static lab.sensorgrid.flink.Readings.TENANT;
import static lab.sensorgrid.flink.Readings.climate;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RoomStatsAggregateTest {
  private final RoomStatsAggregate agg = new RoomStatsAggregate();

  @Test
  void summarisesARoom() {
    RoomStatsAggregate.Acc acc = agg.createAccumulator();
    agg.add(climate("A", "Floor 1", 1, 20.0, true), acc);
    agg.add(climate("A", "Floor 1", 2, 22.0, false), acc);
    agg.add(climate("B", "Floor 1", 3, 23.5, false), acc);

    RoomStats s = RoomStatsAggregate.toStats(TENANT + "|Floor 1", 0, 300_000, acc);
    assertThat(s.id).isEqualTo(TENANT + "|Floor 1|0");
    assertThat(s.tenantId).isEqualTo(TENANT);
    assertThat(s.room).isEqualTo("Floor 1");
    assertThat(s.readings).isEqualTo(3);
    assertThat(s.devices).isEqualTo(2);
    RoomStats.FieldStats t = s.fields.get("temperatureC");
    assertThat(t.avg).isEqualTo(21.83);
    assertThat(t.min).isEqualTo(20.0);
    assertThat(t.max).isEqualTo(23.5);
    assertThat(t.count).isEqualTo(3);
    assertThat(s.flags.get("motion").share).isEqualTo(0.33);
  }

  @Test
  void aRoomNameMayContainTheSeparator() {
    RoomStats s =
        RoomStatsAggregate.toStats(TENANT + "|A|B", 0, 1, agg.createAccumulator());
    assertThat(s.room).isEqualTo("A|B");
  }

  @Test
  void mergesAccumulators() {
    RoomStatsAggregate.Acc a = agg.add(climate("A", "R", 1, 10, true), agg.createAccumulator());
    RoomStatsAggregate.Acc b = agg.add(climate("B", "R", 2, 30, true), agg.createAccumulator());
    RoomStats s = RoomStatsAggregate.toStats(TENANT + "|R", 0, 1, agg.merge(a, b));
    assertThat(s.fields.get("temperatureC").avg).isEqualTo(20.0);
    assertThat(s.devices).isEqualTo(2);
    assertThat(s.flags.get("motion").share).isEqualTo(1.0);
  }
}
