package lab.sensorgrid.flink;

/** Test readings. */
final class Readings {
  static final String TENANT = "6b28881c49225d5fa7e751a7";

  private Readings() {}

  static Reading door(String device, long ts, boolean closed) {
    Reading r = base(device, "D5-00-01", ts);
    r.flags.put("closed", closed);
    r.id = device + "|" + ts + "|" + closed;
    return r;
  }

  static Reading climate(String device, String room, long ts, double tempC, boolean motion) {
    Reading r = base(device, "A5-09-04", ts);
    r.room = room;
    r.numbers.put("temperatureC", tempC);
    r.flags.put("motion", motion);
    r.id = device + "|" + ts;
    return r;
  }

  private static Reading base(String device, String eep, long ts) {
    Reading r = new Reading();
    r.tenantId = TENANT;
    r.deviceId = device;
    r.eep = eep;
    r.room = "Floor 1";
    r.ts = ts;
    return r;
  }
}
