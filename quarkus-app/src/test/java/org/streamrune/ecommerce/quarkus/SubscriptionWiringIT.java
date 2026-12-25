package org.streamrune.ecommerce.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.subscription.AppendSignal;

/**
 * The app hands the framework's {@link AppendSignal} to the subscriptions it builds, and its saga
 * states where it begins.
 *
 * <p>The app of this class runs with a signal that records the thread of every loop that waits on
 * it. A subscription that got no signal sleeps its polling interval without asking it, so its
 * thread is missing. The framework builds the runner of the projections here, so their threads are
 * listed as well.
 *
 * <p>The database holds one event, two days old, and no checkpoint ({@link StoredHistory}). The
 * framework refuses a saga that states no start on such a history: its subscription stops and
 * delivers nothing. The saga of the app states its start, so its checkpoint passes the event.
 */
@QuarkusTest
@TestProfile(SubscriptionWiringIT.RecordingSignalProfile.class)
class SubscriptionWiringIT {

  /** The recording signal in place of the framework's, and a database that holds an old event. */
  public static class RecordingSignalProfile implements QuarkusTestProfile {
    @Override
    public Set<Class<?>> getEnabledAlternatives() {
      return Set.of(RecordingSignal.class);
    }

    @Override
    public List<TestResourceEntry> testResources() {
      return List.of(new TestResourceEntry(PostgresWithHistory.class));
    }

    @Override
    public boolean disableGlobalTestResources() {
      return true;
    }
  }

  /** PostgreSQL with one old event. */
  public static class PostgresWithHistory extends PostgresTestResource {
    @Override
    public Map<String, String> start() {
      Map<String, String> properties = super.start();
      StoredHistory.in(
          properties.get("quarkus.datasource.jdbc.url"),
          properties.get("quarkus.datasource.username"),
          properties.get("quarkus.datasource.password"));
      return properties;
    }
  }

  @Inject RecordingSignal signal;

  @Inject DataSource dataSource;

  @Test
  void everySubscriptionWaitsOnTheSignalAndTheSagaBeginsOnStoredHistory() throws Exception {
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

  /** The checkpoint of the saga's subscription, or 0 while it has none. */
  private long sagaCheckpoint() throws SQLException {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT last_offset FROM subscription_checkpoint"
                    + " WHERE projection_name = 'order-fulfillment-saga'");
        var rs = ps.executeQuery()) {
      return rs.next() ? rs.getLong(1) : 0;
    }
  }

  /** An append signal that never signals and keeps the names of the threads that waited on it. */
  @Alternative
  @Singleton
  public static class RecordingSignal implements AppendSignal {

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
