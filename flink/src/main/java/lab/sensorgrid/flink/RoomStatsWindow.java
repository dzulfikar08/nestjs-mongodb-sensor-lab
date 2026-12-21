package lab.sensorgrid.flink;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Adds what the accumulator doesn't know: the room (the key) and the window's bounds. */
public class RoomStatsWindow
    extends ProcessWindowFunction<RoomStatsAggregate.Acc, RoomStats, String, TimeWindow> {
  @Override
  public void process(
      String key, Context ctx, Iterable<RoomStatsAggregate.Acc> accs, Collector<RoomStats> out) {
    TimeWindow w = ctx.window();
    for (RoomStatsAggregate.Acc acc : accs)
      out.collect(RoomStatsAggregate.toStats(key, w.getStart(), w.getEnd(), acc));
  }
}
