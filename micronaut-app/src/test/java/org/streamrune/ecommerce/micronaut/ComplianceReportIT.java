package org.streamrune.ecommerce.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import io.micronaut.core.type.Argument;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.MediaType;
import io.micronaut.http.MutableHttpRequest;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * {@code GET /api/audit/compliance-report}: the report of the audit trail for an {@code ADMIN}, a
 * {@code ComplianceReportQuery} dispatched on the query bus. The query is {@code @Auditable}, so
 * the request is itself a row of the trail it reports on.
 */
@MicronautTest(transactional = false)
class ComplianceReportIT extends AbstractIntegrationTest {

  private static final String REPORT = "/api/audit/compliance-report";

  @Inject
  @Client("/")
  HttpClient client;

  private void createProduct(String actor, String productId) {
    String body =
        """
        {"productId": "%s", "name": "Report Widget", "description": "report",
         "category": "Test", "price": 5.00}"""
            .formatted(productId);
    var response =
        client
            .toBlocking()
            .exchange(
                HttpRequest.POST("/api/products", body)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-User-Role", "ADMIN")
                    .header("X-User-Id", actor));
    assertThat(response.getStatus().getCode()).isBetween(200, 299);
  }

  private MutableHttpRequest<?> reportRequest(String user, String role, String query) {
    MutableHttpRequest<?> request = HttpRequest.GET(REPORT + query);
    if (user != null) {
      request = request.header("X-User-Id", user);
    }
    if (role != null) {
      request = request.header("X-User-Role", role);
    }
    return request;
  }

  private int statusOf(String user, String role, String query) {
    try {
      return client.toBlocking().exchange(reportRequest(user, role, query)).getStatus().getCode();
    } catch (HttpClientResponseException refusal) {
      return refusal.getStatus().getCode();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void anAdminGetsTheReportOfTheCommandsIssuedInTheRange() {
    String actor = "report-actor-" + System.nanoTime();
    Instant from = Instant.now().minusSeconds(5);
    for (int i = 1; i <= 3; i++) {
      createProduct(actor, "report-p-" + System.nanoTime());
    }
    Instant to = Instant.now().plusSeconds(60);

    Map<String, Object> report =
        client
            .toBlocking()
            .retrieve(
                reportRequest(
                    "report-admin-" + System.nanoTime(), "ADMIN", "?from=" + from + "&to=" + to),
                Argument.mapOf(String.class, Object.class));

    assertThat(report).containsKeys("from", "to", "totalCommands", "totalQueries", "totalFailures");
    assertThat(((Number) report.get("totalCommands")).longValue()).isGreaterThanOrEqualTo(3);
    assertThat((Map<String, Object>) report.get("activityByUser")).containsEntry(actor, 3);
    assertThat((Map<String, Object>) report.get("commandCountsByType"))
        .anySatisfy(
            (type, count) -> {
              assertThat(type).contains("CreateProduct");
              assertThat(((Number) count).longValue()).isGreaterThanOrEqualTo(3);
            });
  }

  @Test
  void theRequestForTheReportIsInTheAuditTrail() {
    String reporter = "report-reader-" + System.nanoTime();
    assertThat(
            statusOf(
                reporter,
                "ADMIN",
                "?from=" + Instant.now().minusSeconds(60) + "&to=" + Instant.now()))
        .isEqualTo(200);

    List<Map<String, Object>> trail =
        client
            .toBlocking()
            .retrieve(
                HttpRequest.GET("/api/audit/commands?limit=500")
                    .header("X-User-Id", "report-admin")
                    .header("X-User-Role", "ADMIN"),
                Argument.listOf(Argument.mapOf(String.class, Object.class)));

    assertThat(trail)
        .anySatisfy(
            row -> {
              assertThat(row.get("userId")).isEqualTo(reporter);
              assertThat((String) row.get("commandType")).contains("ComplianceReportQuery");
              assertThat(row.get("outcome")).isEqualTo("SUCCESS");
              assertThat(row.get("commandId")).isEqualTo("");
              assertThat(row.get("aggregateId")).isEqualTo("");
            });
  }

  @Test
  void aCallerWhoIsNotAnAdminIsRefused() {
    String range = "?from=2026-01-01T00:00:00Z&to=2026-12-31T00:00:00Z";
    assertThat(statusOf(null, null, range)).isEqualTo(403);
    assertThat(statusOf("cust-1", "CUSTOMER", range)).isEqualTo(403);
  }

  @Test
  void aMissingOrUnreadableRangeIsA400() {
    for (String query :
        new String[] {
          "",
          "?from=2026-01-01T00:00:00Z",
          "?to=2026-12-31T00:00:00Z",
          "?from=yesterday&to=2026-12-31T00:00:00Z",
          "?from=2026-01-01T00:00:00Z&to=",
          "?from=2026-12-31T00:00:00Z&to=2026-01-01T00:00:00Z"
        }) {
      assertThat(statusOf("report-admin", "ADMIN", query)).as(query).isEqualTo(400);
    }
  }
}
