package lab.sensorgrid.flink;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * The registry over HTTP(S): basic auth as the job's own user, and a PEM CA to trust (the
 * lab's) for https.
 */
public final class HttpSchemaRegistry implements SchemaRegistry {
  private final String url;
  private final HttpClient client;
  private final String authorization;

  /** Settings that travel in the job graph: everything but the password. */
  public record Settings(String url, String username, String caFile)
      implements SchemaRegistry.Factory {
    @Override
    public SchemaRegistry open() {
      return new HttpSchemaRegistry(this, System.getenv("SCHEMA_REGISTRY_PASSWORD"));
    }
  }

  HttpSchemaRegistry(Settings s, String password) {
    this.url = s.url().replaceAll("/+$", "");
    HttpClient.Builder b = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10));
    if (s.caFile() != null) b.sslContext(trusting(s.caFile()));
    this.client = b.build();
    this.authorization =
        s.username() == null
            ? null
            : "Basic "
                + Base64.getEncoder()
                    .encodeToString(
                        (s.username() + ":" + (password == null ? "" : password))
                            .getBytes(StandardCharsets.UTF_8));
  }

  private static SSLContext trusting(String caFile) {
    try (InputStream in = new FileInputStream(caFile)) {
      KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
      ks.load(null, null);
      int i = 0;
      for (Certificate c : CertificateFactory.getInstance("X.509").generateCertificates(in))
        ks.setCertificateEntry("ca-" + i++, c);
      TrustManagerFactory tmf =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(ks);
      SSLContext ctx = SSLContext.getInstance("TLS");
      ctx.init(null, tmf.getTrustManagers(), null);
      return ctx;
    } catch (IOException | GeneralSecurityException e) {
      throw new IllegalStateException("can't read the registry's CA " + caFile, e);
    }
  }

  private HttpResponse<String> send(String path, String body) throws IOException {
    HttpRequest.Builder r =
        HttpRequest.newBuilder(URI.create(url + path))
            .timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/vnd.schemaregistry.v1+json");
    if (authorization != null) r.header("Authorization", authorization);
    r = body == null ? r.GET() : r.POST(HttpRequest.BodyPublishers.ofString(body));
    try {
      return client.send(r.build(), HttpResponse.BodyHandlers.ofString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("interrupted", e);
    }
  }

  @Override
  public int register(String subject, String schema) throws IOException {
    HttpResponse<String> res =
        send(
            "/subjects/" + URLEncoder.encode(subject, StandardCharsets.UTF_8) + "/versions",
            Json.MAPPER.writeValueAsString(Map.of("schema", schema)));
    JsonNode body = parse(res.body());
    if (res.statusCode() != 200 || !body.path("id").canConvertToInt())
      throw new IOException(
          "schema registry refused " + subject + ": " + res.statusCode() + " "
              + body.path("message").asText(""));
    return body.get("id").asInt();
  }

  @Override
  public String schema(int id) throws IOException {
    HttpResponse<String> res = send("/schemas/ids/" + id, null);
    if (res.statusCode() == 404) return null;
    if (res.statusCode() != 200)
      throw new IOException("schema registry: schema " + id + ": " + res.statusCode());
    return parse(res.body()).path("schema").asText();
  }

  private static JsonNode parse(String body) {
    try {
      return Json.MAPPER.readTree(body);
    } catch (IOException e) {
      return Json.MAPPER.createObjectNode();
    }
  }
}
