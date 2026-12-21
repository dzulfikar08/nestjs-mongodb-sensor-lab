package lab.sensorgrid.flink;

import static lab.sensorgrid.flink.Readings.door;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.StreamFilter;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class DropRepeatsTest {
  @Test
  void keepsTheFirstCopyOfEachId() throws Exception {
    try (var h =
        new KeyedOneInputStreamOperatorTestHarness<String, Reading, Reading>(
            new StreamFilter<>(new DropRepeats(Duration.ofHours(1))), r -> r.id, Types.STRING)) {
      h.open();
      Reading a = door("D1", 1000, false);
      Reading copy = door("D1", 1000, false); // another gateway, or a republished batch
      Reading b = door("D1", 2000, true);
      h.processElement(a, a.ts);
      h.processElement(copy, copy.ts);
      h.processElement(b, b.ts);
      assertThat(h.extractOutputValues()).extracting(r -> r.id).containsExactly(a.id, b.id);
    }
  }
}
