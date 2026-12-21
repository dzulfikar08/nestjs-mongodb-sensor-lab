package lab.sensorgrid.flink;

import static lab.sensorgrid.flink.Readings.door;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs the function in Flink's operator harness: real keyed state and event-time timers. */
class DoorOpenAlertTest {
  private static final long MIN = 60_000;
  private KeyedOneInputStreamOperatorTestHarness<String, Reading, AlertEvent> h;

  @BeforeEach
  void setUp() throws Exception {
    h =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(new DoorOpenAlert(Duration.ofMinutes(10))),
            r -> r.deviceId,
            Types.STRING);
    h.open();
  }

  @AfterEach
  void tearDown() throws Exception {
    h.close();
  }

  private void read(Reading r) throws Exception {
    h.processElement(r, r.ts);
  }

  private List<AlertEvent> out() {
    return h.extractOutputValues();
  }

  @Test
  void raisesWhenTheWatermarkPassesTheThreshold() throws Exception {
    read(door("D1", 0, false));
    read(door("D1", 5 * MIN, false)); // still open: no second timer
    h.processWatermark(10 * MIN - 1);
    assertThat(out()).isEmpty();

    h.processWatermark(10 * MIN);
    assertThat(out()).hasSize(1);
    AlertEvent e = out().get(0);
    assertThat(e.type).isEqualTo("door-open");
    assertThat(e.id).isEqualTo("D1|0");
    assertThat(e.openedAt).isZero();
    assertThat(e.at).isEqualTo(10 * MIN);
  }

  @Test
  void closesTheAlertItRaised() throws Exception {
    read(door("D1", 0, false));
    h.processWatermark(11 * MIN);
    read(door("D1", 12 * MIN, true));
    assertThat(out()).extracting(a -> a.type).containsExactly("door-open", "door-closed");
    assertThat(out().get(1).id).isEqualTo("D1|0");
    assertThat(out().get(1).at).isEqualTo(12 * MIN);
  }

  @Test
  void aShortOpeningRaisesNothing() throws Exception {
    read(door("D1", 0, false));
    read(door("D1", 2 * MIN, true));
    h.processWatermark(60 * MIN); // the cancelled timer doesn't fire
    assertThat(out()).isEmpty();
    // and the next opening starts its own clock
    read(door("D1", 61 * MIN, false));
    h.processWatermark(71 * MIN);
    assertThat(out()).extracting(a -> a.id).containsExactly("D1|" + 61 * MIN);
  }

  @Test
  void ignoresAClosedReadingOlderThanTheOpening() throws Exception {
    read(door("D1", 5 * MIN, false));
    read(door("D1", 4 * MIN, true)); // reordered: from before the door opened
    h.processWatermark(15 * MIN);
    assertThat(out()).extracting(a -> a.type).containsExactly("door-open");
  }

  @Test
  void keepsDevicesApart() throws Exception {
    read(door("D1", 0, false));
    read(door("D2", 0, false));
    read(door("D2", MIN, true));
    h.processWatermark(10 * MIN);
    assertThat(out()).extracting(a -> a.deviceId).containsExactly("D1");
  }
}
