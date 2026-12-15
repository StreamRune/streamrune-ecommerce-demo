package org.streamrune.ecommerce.quarkus;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasKey;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import io.restassured.path.json.JsonPath;
import io.restassured.specification.RequestSpecification;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * {@code GET /api/audit/compliance-report}: the report of the audit trail for an {@code ADMIN}, a
 * {@code ComplianceReportQuery} dispatched on the query bus. The query is {@code @Auditable}, so
 * the request is itself a row of the trail it reports on.
 */
@QuarkusTest
@QuarkusTestResource(PostgresTestResource.class)
class ComplianceReportIT {

  private static final String REPORT = "/api/audit/compliance-report";

  private void createProduct(String actor, String productId) {
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", actor)
        .contentType(ContentType.JSON)
        .body(
            """
            {"productId": "%s", "name": "Report Widget", "description": "report",
             "category": "Test", "price": 5.00}"""
                .formatted(productId))
        .when()
        .post("/api/products")
        .then()
        .statusCode(200);
  }

  private io.restassured.response.Response report(String user, String role, String query) {
    RequestSpecification request = given();
    if (user != null) {
      request = request.header("X-User-Id", user);
    }
    if (role != null) {
      request = request.header("X-User-Role", role);
    }
    return request.when().get(REPORT + query);
  }

  @Test
  void anAdminGetsTheReportOfTheCommandsIssuedInTheRange() {
    String actor = "report-actor-" + System.nanoTime();
    Instant from = Instant.now().minusSeconds(5);
    for (int i = 1; i <= 3; i++) {
      createProduct(actor, "report-p-" + System.nanoTime());
    }
    Instant to = Instant.now().plusSeconds(60);

    JsonPath report =
        report("report-admin-" + System.nanoTime(), "ADMIN", "?from=" + from + "&to=" + to)
            .then()
            .statusCode(200)
            .body("$", hasKey("from"))
            .body("$", hasKey("to"))
            .body("$", hasKey("totalQueries"))
            .body("$", hasKey("totalFailures"))
            .extract()
            .jsonPath();

    assertThat(report.getLong("totalCommands")).isGreaterThanOrEqualTo(3);
    assertThat(report.getInt("activityByUser." + actor)).isEqualTo(3);
    Map<String, Object> byType = report.getMap("commandCountsByType");
    assertThat(byType)
        .anySatisfy(
            (type, count) -> {
              assertThat(type).contains("CreateProduct");
              assertThat(((Number) count).longValue()).isGreaterThanOrEqualTo(3);
            });
  }

  @Test
  void theRequestForTheReportIsInTheAuditTrail() {
    String reporter = "report-reader-" + System.nanoTime();
    report(reporter, "ADMIN", "?from=" + Instant.now().minusSeconds(60) + "&to=" + Instant.now())
        .then()
        .statusCode(200);

    List<Map<String, Object>> trail =
        given()
            .header("X-User-Id", "report-admin")
            .header("X-User-Role", "ADMIN")
            .when()
            .get("/api/audit/commands?limit=500")
            .then()
            .statusCode(200)
            .extract()
            .jsonPath()
            .getList("");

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
    report(null, null, range).then().statusCode(403);
    report("cust-1", "CUSTOMER", range).then().statusCode(403);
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
      report("report-admin", "ADMIN", query).then().statusCode(400);
    }
  }
}
