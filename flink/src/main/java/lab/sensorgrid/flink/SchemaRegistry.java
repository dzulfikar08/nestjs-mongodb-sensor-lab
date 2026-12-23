package lab.sensorgrid.flink;

import java.io.IOException;
import java.io.Serializable;

/**
 * The two calls of the Confluent Schema Registry API the job needs (Karapace on k3s speaks
 * it), as on the NestJS side (src/common/schema-registry.ts).
 */
public interface SchemaRegistry {
  /**
   * The schema's id under the subject: a new version if the registry's compatibility rule
   * allows it, the existing id if it's already there. Throws if refused or unreachable.
   */
  int register(String subject, String schema) throws IOException;

  /** The schema with this id, or null if the registry doesn't know it. */
  String schema(int id) throws IOException;

  /**
   * Makes the client where it runs (the job graph carries only this, so no password: the
   * HTTP client reads it from its own pod's environment).
   */
  @FunctionalInterface
  interface Factory extends Serializable {
    SchemaRegistry open();
  }
}
