package org.streamrune.ecommerce.micronaut.config;

import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import jakarta.inject.Singleton;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;
import org.streamrune.runtime.SimpleQueryBus;

/**
 * Registers the handler of {@link ComplianceReportQuery} on the application's query bus when the
 * application starts: the report is the backend's {@code
 * org.streamrune.core.audit.ComplianceReportQuery} service, asked for the query's time range.
 */
@Singleton
public class ComplianceReportHandler implements ApplicationEventListener<StartupEvent> {

  private final SimpleQueryBus queryBus;
  private final org.streamrune.core.audit.ComplianceReportQuery reports;

  public ComplianceReportHandler(
      SimpleQueryBus queryBus, org.streamrune.core.audit.ComplianceReportQuery reports) {
    this.queryBus = queryBus;
    this.reports = reports;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    queryBus.register(ComplianceReportQuery.class, q -> reports.generate(q.from(), q.to()));
  }
}
