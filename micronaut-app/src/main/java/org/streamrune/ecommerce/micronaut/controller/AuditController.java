package org.streamrune.ecommerce.micronaut.controller;

import io.micronaut.http.annotation.*;
import jakarta.inject.Inject;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.streamrune.core.QueryBus;
import org.streamrune.core.audit.ComplianceReport;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;

/**
 * The command audit log and the compliance report, for the {@code ADMIN} role ({@code 403}
 * otherwise): a row names the user who sent a command and the aggregate it was sent to, for every
 * customer.
 *
 * <p>The report is a {@link ComplianceReportQuery} dispatched on the application's {@link
 * QueryBus}, whose {@code AuditingQueryBus} records the dispatch, because the query is
 * {@code @Auditable}: asking for a report is itself a row of the audit trail.
 */
@Controller("/api/audit")
public class AuditController {

  @Inject DataSource dataSource;
  @Inject QueryBus queryBus;

  @Get("/commands")
  public List<Map<String, Object>> commandAuditLog(
      @QueryValue(value = "limit", defaultValue = "100") int limit) {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    var results = new ArrayList<Map<String, Object>>();
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT id, command_id, command_type, aggregate_id, user_id, occurred_at, outcome, "
                    + "error_message, event_count FROM audit_log ORDER BY occurred_at DESC LIMIT ?")) {
      ps.setInt(1, limit);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          results.add(
              Map.of(
                  "id", rs.getLong("id"),
                  "commandId", rs.getString("command_id") != null ? rs.getString("command_id") : "",
                  "commandType", rs.getString("command_type"),
                  "aggregateId",
                      rs.getString("aggregate_id") != null ? rs.getString("aggregate_id") : "",
                  "userId", rs.getString("user_id") != null ? rs.getString("user_id") : "",
                  "occurredAt", rs.getTimestamp("occurred_at").toInstant().toString(),
                  "outcome", rs.getString("outcome"),
                  "eventCount", rs.getInt("event_count")));
        }
      }
    } catch (Exception e) {
      throw new RuntimeException("Failed to query audit log", e);
    }
    return results;
  }

  /**
   * The compliance report of the audit trail between two instants, inclusive: how many commands and
   * queries ran, how many failed, and the counts by type and by user. {@code from} and {@code to}
   * are ISO-8601 instants ({@code 2026-01-01T00:00:00Z}); a missing or unreadable one, or a {@code
   * from} after the {@code to}, is {@code 400}.
   */
  @Get("/compliance-report")
  public ComplianceReport complianceReport(
      @QueryValue(value = "from", defaultValue = "") String from,
      @QueryValue(value = "to", defaultValue = "") String to) {
    Instant start = RequestChecks.instant(from, "from");
    Instant end = RequestChecks.instant(to, "to");
    RequestChecks.notAfter(start, end, "from", "to");
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    return queryBus.dispatch(new ComplianceReportQuery(start, end));
  }
}
