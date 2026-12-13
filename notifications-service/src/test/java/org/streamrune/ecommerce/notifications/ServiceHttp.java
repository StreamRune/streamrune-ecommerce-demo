package org.streamrune.ecommerce.notifications;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

/** The service's HTTP endpoints, called over real HTTP as an operator or a probe would. */
final class ServiceHttp {

  private static final ObjectMapper JSON = new ObjectMapper();

  private final HttpClient http = HttpClient.newHttpClient();
  private final URL base;

  ServiceHttp(URL base) {
    this.base = base;
  }

  HttpResponse<String> get(String path, String userId, String role) throws Exception {
    HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(base.toString()).resolve(path)).GET();
    if (userId != null) {
      request.header("X-User-Id", userId);
    }
    if (role != null) {
      request.header("X-User-Role", role);
    }
    return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  /** {@code GET /received} as an ADMIN, every row. */
  List<Map<String, Object>> received() throws Exception {
    HttpResponse<String> answer = get("received", "admin-1", "ADMIN");
    if (answer.statusCode() != 200) {
      throw new AssertionError("GET /received answered " + answer.statusCode());
    }
    return JSON.readValue(answer.body(), new TypeReference<>() {});
  }

  /** The rows of {@code GET /received} for one entry id. */
  List<Map<String, Object>> received(String entryId) throws Exception {
    return received().stream().filter(row -> entryId.equals(row.get("entryId"))).toList();
  }
}
