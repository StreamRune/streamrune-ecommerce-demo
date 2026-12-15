package org.streamrune.ecommerce.quarkus.config;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;
import org.streamrune.runtime.SimpleQueryBus;

/**
 * Registers the handler of {@link ComplianceReportQuery} on the application's query bus when the
 * application starts: the report is the backend's {@code
 * org.streamrune.core.audit.ComplianceReportQuery} service, asked for the query's time range.
 */
@ApplicationScoped
public class ComplianceReportHandler {

  void register(
      @Observes StartupEvent startup,
      SimpleQueryBus queryBus,
      org.streamrune.core.audit.ComplianceReportQuery reports) {
    queryBus.register(ComplianceReportQuery.class, q -> reports.generate(q.from(), q.to()));
  }
}
