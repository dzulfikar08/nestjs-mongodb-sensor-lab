package lab.sensorgrid.flink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Iterator;
import java.util.Map;

/** JSON in and out. ObjectMapper is thread-safe once configured, so one is shared. */
public final class Json {
  static final ObjectMapper MAPPER = new ObjectMapper();

  private Json() {}

  /** A reading, or null for anything that isn't one (skipped, not retried). */
  public static Reading parseReading(byte[] bytes) {
    if (bytes == null) return null;
    JsonNode n;
    try {
      n = MAPPER.readTree(bytes);
    } catch (java.io.IOException e) {
      return null;
    }
    if (n == null
        || !n.path("id").isTextual()
        || !n.path("tenantId").isTextual()
        || !n.path("deviceId").isTextual()
        || !n.path("eep").isTextual()
        || !n.path("ts").canConvertToLong()
        || !n.path("values").isObject()) return null;
    Reading r = new Reading();
    r.id = n.get("id").asText();
    r.tenantId = n.get("tenantId").asText();
    r.deviceId = n.get("deviceId").asText();
    r.eep = n.get("eep").asText();
    r.room = n.path("room").isTextual() ? n.get("room").asText() : null;
    r.ts = n.get("ts").asLong();
    Iterator<Map.Entry<String, JsonNode>> fields = n.get("values").fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> f = fields.next();
      if (f.getValue().isBoolean()) r.flags.put(f.getKey(), f.getValue().asBoolean());
      else if (f.getValue().isNumber()) r.numbers.put(f.getKey(), f.getValue().asDouble());
    }
    return r;
  }

  public static byte[] write(Object value) {
    try {
      return MAPPER.writeValueAsBytes(value);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }
}
