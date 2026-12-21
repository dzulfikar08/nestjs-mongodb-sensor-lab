package lab.sensorgrid.flink;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Folds a room's readings into running sums as they arrive, so a window keeps one
 * small accumulator instead of every reading. Numbers: sum, min, max, count. Yes/no
 * fields: how often true, out of how many.
 */
public class RoomStatsAggregate
    implements AggregateFunction<Reading, RoomStatsAggregate.Acc, RoomStatsAggregate.Acc> {

  public static class Acc {
    public long readings;
    public Set<String> devices = new HashSet<>();
    public Map<String, double[]> numbers = new HashMap<>(); // sum, min, max, count
    public Map<String, long[]> flags = new HashMap<>(); // true, count
  }

  @Override
  public Acc createAccumulator() {
    return new Acc();
  }

  @Override
  public Acc add(Reading r, Acc acc) {
    acc.readings++;
    acc.devices.add(r.deviceId);
    r.numbers.forEach(
        (field, v) -> {
          double[] s = acc.numbers.get(field);
          if (s == null) acc.numbers.put(field, new double[] {v, v, v, 1});
          else {
            s[0] += v;
            s[1] = Math.min(s[1], v);
            s[2] = Math.max(s[2], v);
            s[3]++;
          }
        });
    r.flags.forEach(
        (field, v) -> {
          long[] s = acc.flags.computeIfAbsent(field, k -> new long[2]);
          if (v) s[0]++;
          s[1]++;
        });
    return acc;
  }

  @Override
  public Acc getResult(Acc acc) {
    return acc;
  }

  /** Used by merging windows (sessions); tumbling windows never merge. */
  @Override
  public Acc merge(Acc a, Acc b) {
    a.readings += b.readings;
    a.devices.addAll(b.devices);
    b.numbers.forEach(
        (field, s) ->
            a.numbers.merge(
                field,
                s,
                (x, y) -> new double[] {x[0] + y[0], Math.min(x[1], y[1]), Math.max(x[2], y[2]), x[3] + y[3]}));
    b.flags.forEach(
        (field, s) -> a.flags.merge(field, s, (x, y) -> new long[] {x[0] + y[0], x[1] + y[1]}));
    return a;
  }

  /** The result for one window, rounded for people. */
  static RoomStats toStats(String key, long start, long end, Acc acc) {
    RoomStats s = new RoomStats();
    // key = tenantId|room; a tenant id is 24 hex digits, so the first | splits it.
    int bar = key.indexOf('|');
    s.tenantId = key.substring(0, bar);
    s.room = key.substring(bar + 1);
    s.windowStart = start;
    s.windowEnd = end;
    s.id = key + "|" + start;
    s.readings = acc.readings;
    s.devices = acc.devices.size();
    acc.numbers.forEach(
        (field, v) -> {
          RoomStats.FieldStats f = new RoomStats.FieldStats();
          f.avg = round(v[0] / v[3]);
          f.min = v[1];
          f.max = v[2];
          f.count = (long) v[3];
          s.fields.put(field, f);
        });
    acc.flags.forEach(
        (field, v) -> {
          RoomStats.FlagStats f = new RoomStats.FlagStats();
          f.share = round((double) v[0] / v[1]);
          f.count = v[1];
          s.flags.put(field, f);
        });
    return s;
  }

  private static double round(double v) {
    return Math.round(v * 100) / 100.0;
  }
}
