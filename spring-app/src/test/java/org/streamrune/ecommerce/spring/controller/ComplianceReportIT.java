package org.streamrune.ecommerce.spring.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.streamrune.ecommerce.spring.AbstractIntegrationTest;

/**
 * {@code GET /api/audit/compliance-report}: the report of the audit trail for an {@code ADMIN}, a
 * {@code ComplianceReportQuery} dispatched on the query bus. The query is {@code @Auditable}, so
 * the request is itself a row of the trail it reports on.
 */
class ComplianceReportIT extends AbstractIntegrationTest {

  private static final String REPORT = "/api/audit/compliance-report";

  private void createProduct(String actor, String productId) {
    client
        .post()
        .uri("/api/products")
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", actor)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(
            """
            {"productId": "%s", "name": "Report Widget", "description": "report",
             "category": "Test", "price": 5.00}"""
                .formatted(productId))
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
  }

  private WebTestClient.ResponseSpec report(String user, String role, String query) {
    WebTestClient.RequestHeadersSpec<?> request = client.get().uri(REPORT + query);
    if (user != null) {
      request = request.header("X-User-Id", user);
    }
    if (role != null) {
      request = request.header("X-User-Role", role);
    }
    return request.exchange();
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
        report("report-admin-" + System.nanoTime(), "ADMIN", "?from=" + from + "&to=" + to)
            .expectStatus()
            .isOk()
            .expectBody(Map.class)
            .returnResult()
            .getResponseBody();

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
  @SuppressWarnings("unchecked")
  void theRequestForTheReportIsInTheAuditTrail() {
    String reporter = "report-reader-" + System.nanoTime();
    report(reporter, "ADMIN", "?from=" + Instant.now().minusSeconds(60) + "&to=" + Instant.now())
        .expectStatus()
        .isOk();

    List<Map<String, Object>> trail =
        client
            .get()
            .uri("/api/audit/commands?limit=500")
            .header("X-User-Id", "report-admin")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();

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
    report(null, null, range).expectStatus().isForbidden();
    report("cust-1", "CUSTOMER", range).expectStatus().isForbidden();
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
      report("report-admin", "ADMIN", query).expectStatus().isBadRequest();
    }
  }
}
