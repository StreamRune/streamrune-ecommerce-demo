package org.streamrune.ecommerce.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.streamrune.core.subscription.AppendSignal;

/**
 * The app hands the framework's {@link AppendSignal} to the subscriptions it builds, and its saga
 * states where it begins.
 *
 * <p>The app of this class runs with a signal that records the thread of every loop that waits on
 * it. A subscription that got no signal sleeps its polling interval without asking it, so its
 * thread is missing. The app builds the runner of its projections itself, so their threads are
 * listed too.
 *
 * <p>The database holds one event, two days old, and no checkpoint ({@link StoredHistory}). The
 * framework refuses a saga that states no start on such a history: its subscription stops and
 * delivers nothing. The saga of the app states its start, so its checkpoint passes the event.
 */
class SubscriptionWiringIT {

  private static final String DATABASE = "subscription_wiring";

  private ConfigurableApplicationContext app;

  @AfterEach
  void stop() {
    if (app != null) {
      app.close();
    }
  }

  @Test
  void everySubscriptionWaitsOnTheSignalAndTheSagaBeginsOnStoredHistory() throws Exception {
    createDatabase();
    var postgres = AbstractIntegrationTest.POSTGRES;
    StoredHistory.in(databaseUrl(), postgres.getUsername(), postgres.getPassword());
    app = start();
    RecordingSignal signal = app.getBean(RecordingSignal.class);

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () ->
                assertThat(signal.waiting)
                    .contains(
                        "streamrune-poll-products",
                        "streamrune-poll-orders",
                        "streamrune-poll-customers",
                        "streamrune-poll-inventory",
                        "streamrune-poll-order-fulfillment-saga",
                        "streamrune-poll-payment-process-manager",
                        "streamrune-poll-order-cancellation",
                        "streamrune-poll-order-shipment"));
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertThat(sagaCheckpoint()).isPositive());
  }

  private static ConfigurableApplicationContext start() {
    var postgres = AbstractIntegrationTest.POSTGRES;
    return new SpringApplicationBuilder(SpringEcommerceApplication.class, SignalConfig.class)
        .run(
            "--server.port=0",
            "--spring.datasource.url=" + databaseUrl(),
            "--spring.datasource.username=" + postgres.getUsername(),
            "--spring.datasource.password=" + postgres.getPassword(),
            "--spring.rabbitmq.listener.simple.auto-startup=false",
            "--streamrune.outbox.enabled=false",
            "--streamrune.polling-interval=500ms");
  }

  /** The checkpoint of the saga's subscription, or 0 while it has none. */
  private long sagaCheckpoint() throws SQLException {
    try (var conn = app.getBean(DataSource.class).getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT last_offset FROM subscription_checkpoint"
                    + " WHERE projection_name = 'order-fulfillment-saga'");
        var rs = ps.executeQuery()) {
      return rs.next() ? rs.getLong(1) : 0;
    }
  }

  private static void createDatabase() throws SQLException {
    var postgres = AbstractIntegrationTest.POSTGRES;
    try (var conn =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        var st = conn.createStatement()) {
      st.execute("DROP DATABASE IF EXISTS " + DATABASE + " WITH (FORCE)");
      st.execute("CREATE DATABASE " + DATABASE);
    }
  }

  private static String databaseUrl() {
    return AbstractIntegrationTest.POSTGRES
        .getJdbcUrl()
        .replace("/streamrune_ecommerce", "/" + DATABASE);
  }

  @TestConfiguration
  static class SignalConfig {
    @Bean
    RecordingSignal recordingSignal() {
      return new RecordingSignal();
    }
  }

  /** An append signal that never signals and keeps the names of the threads that waited on it. */
  static class RecordingSignal implements AppendSignal {

    final Set<String> waiting = ConcurrentHashMap.newKeySet();

    @Override
    public long current() {
      return 0;
    }

    @Override
    public boolean awaitChange(long seen, Duration timeout) throws InterruptedException {
      waiting.add(Thread.currentThread().getName());
      Thread.sleep(timeout);
      return false;
    }
  }
}
