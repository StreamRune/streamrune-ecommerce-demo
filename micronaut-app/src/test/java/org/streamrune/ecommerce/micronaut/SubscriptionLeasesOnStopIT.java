package org.streamrune.ecommerce.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micronaut.context.ApplicationContext;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * An app that stops gives every lease back: those of the demo's own subscriptions, and those of the
 * framework's projection runners. Whoever starts next leads at once. The lease lasts a minute here,
 * so a lease that is gone was given back and did not expire.
 */
class SubscriptionLeasesOnStopIT extends AbstractIntegrationTest {

  private static final String DATABASE = "leases_on_stop";

  @Test
  void aStoppedAppHoldsNoLease() throws SQLException {
    execute(POSTGRES.getJdbcUrl(), "DROP DATABASE IF EXISTS " + DATABASE + " WITH (FORCE)");
    execute(POSTGRES.getJdbcUrl(), "CREATE DATABASE " + DATABASE);
    var properties = new HashMap<String, Object>(getProperties());
    properties.put("datasources.default.url", url());
    properties.put("streamrune.subscription.single-active-consumer.lease-ttl", "60s");

    var log = new ListAppender<ILoggingEvent>();
    log.start();
    var logger = (Logger) LoggerFactory.getLogger("org.streamrune");
    logger.addAppender(log);
    try (var app = ApplicationContext.run(properties, "test")) {
      await()
          .atMost(Duration.ofSeconds(30))
          .untilAsserted(
              () ->
                  assertThat(heldLeases())
                      .contains(
                          "saga:order-fulfillment",
                          "payment-process-manager",
                          "order-cancellation",
                          "order-shipment",
                          "customers",
                          "products",
                          "orders",
                          "inventory"));
    } finally {
      logger.detachAppender(log);
    }

    assertThat(heldLeases()).isEmpty();
    assertThat(log.list)
        .extracting(ILoggingEvent::getFormattedMessage)
        .as("the subscriptions stop while the leadership is open")
        .containsSubsequence(
            "StreamRune: stopped order-shipment subscription",
            "StreamRune: stopped order-fulfillment-saga subscription",
            "Closed SubscriptionLeadership");
  }

  private static String url() {
    return POSTGRES.getJdbcUrl().replace("/streamrune_ecommerce", "/" + DATABASE);
  }

  private static List<String> heldLeases() throws SQLException {
    try (var conn =
            DriverManager.getConnection(url(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var st = conn.createStatement();
        var rs =
            st.executeQuery(
                "SELECT consumer_name FROM subscription_leases WHERE lease_until > now()")) {
      List<String> names = new ArrayList<>();
      while (rs.next()) {
        names.add(rs.getString(1));
      }
      return names;
    }
  }

  private static void execute(String url, String sql) throws SQLException {
    try (var conn =
            DriverManager.getConnection(url, POSTGRES.getUsername(), POSTGRES.getPassword());
        var st = conn.createStatement()) {
      st.execute(sql);
    }
  }
}
