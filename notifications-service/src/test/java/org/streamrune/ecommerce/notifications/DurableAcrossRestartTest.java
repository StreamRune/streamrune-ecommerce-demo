package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.CommandBus.CommandResult;
import org.streamrune.core.EventStore;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.EventStoreOptions;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.ecommerce.notifications.NotificationCommand.RecordNotification;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.sqlite.SqliteBackend;

/**
 * The notifications and their deduplication outlive the process: everything is in the SQLite file.
 * The service's own pool, event names, decider and projection run twice on one file, as the service
 * does across a restart; the first run is closed completely, the instance guard released, before
 * the second opens a fresh {@code SqliteDatabase} on the file. The second run finds the row before
 * its projection runner runs, and a delivery of the same entry again appends nothing.
 */
class DurableAcrossRestartTest {

  private static final ProjectionName ROWS =
      ProjectionName.of(ReceivedNotificationsProjection.NAME);

  @TempDir Path directory;

  /**
   * Loads the driver in this class's class loader, which registers it with {@code DriverManager}:
   * the service's {@code @QuarkusTest} classes run in the same JVM and register the driver of the
   * Quarkus class loader, which {@code DriverManager} does not hand to a caller of another one.
   */
  @BeforeAll
  static void registerTheDriver() throws ClassNotFoundException {
    Class.forName("org.sqlite.JDBC");
  }

  @Test
  void rowsAndDeduplicationSurviveARestart() {
    Path file = directory.resolve("notifications.db");
    var command =
        new RecordNotification(
            "entry-restart",
            "OrderConfirmed",
            "{\"orderId\":\"o-restart\"}",
            Instant.now().truncatedTo(ChronoUnit.MICROS));

    try (Service first = new Service(file)) {
      first.projections.start();
      assertThat(first.commandBus.execute(command).events()).hasSize(1);
      await().atMost(10, SECONDS).until(() -> first.row("entry-restart").isPresent());
    }

    try (Service second = new Service(file)) {
      assertThat(second.row("entry-restart"))
          .as("the row, read before the second run's projection has run")
          .contains(
              new ReceivedNotification(
                  "OrderConfirmed",
                  "{\"orderId\":\"o-restart\"}",
                  "entry-restart",
                  command.receivedAt()));

      CommandResult again = second.commandBus.execute(command);

      assertThat(again.events()).as("the decider found the stream in the file").isEmpty();
      assertThat(second.events("entry-restart")).isEqualTo(1);
      assertThat(second.rows()).hasSize(1);
    }
  }

  /** The service's stores, command bus and projection, wired by hand on one file. */
  private static final class Service implements AutoCloseable {

    final HikariDataSource pool;
    final BackendStores stores;
    final ReadModelStore readModels;
    final EventStore eventStore;
    final VirtualThreadCommandBus commandBus;
    final MultiProjectionRunner projections;

    Service(Path file) {
      pool = NotificationsWiring.pool(file);
      stores =
          new SqliteBackend()
              .open(
                  new BackendContext(
                      pool,
                      null,
                      Clock.systemUTC(),
                      StreamRuneMetrics.NOOP,
                      StreamRuneTracing.NOOP,
                      true,
                      true,
                      true));
      readModels = stores.defaultReadModelStore();
      eventStore =
          stores
              .eventStoreFactory(
                  new EventStoreOptions(
                      NotificationsWiring.eventTypes(),
                      List.of(),
                      List.of(),
                      null,
                      null,
                      null,
                      null,
                      null,
                      null,
                      null))
              .create();
      DeciderRegistration<NotificationCommand, NotificationState, NotificationEvent> notifications =
          NotificationsWiring.registration();
      commandBus =
          VirtualThreadCommandBus.builder()
              .eventStore(eventStore)
              .eventTypeRegistry(NotificationsWiring.eventTypes())
              .register(
                  notifications.aggregateType(),
                  notifications.commandType(),
                  notifications.idExtractor(),
                  notifications.decider())
              .build();
      projections =
          MultiProjectionRunner.builder()
              .eventStore(eventStore)
              .subscriptionConfig(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .appendSignal(stores.appendSignal())
              .leadership(stores.leadership(Duration.ofSeconds(30)))
              .register(
                  ROWS,
                  new ReceivedNotificationsProjection(readModels.repository()),
                  ProjectionErrorStrategy.HALT,
                  ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                  readModels.checkpointTarget())
              .build();
    }

    Optional<ReceivedNotification> row(String entryId) {
      return readModels.repository().findById(ROWS, entryId, ReceivedNotification.class);
    }

    List<ReceivedNotification> rows() {
      return readModels.repository().findAll(ROWS, ReceivedNotification.class);
    }

    int events(String entryId) {
      return eventStore
          .load(StreamId.of(NotificationState.TYPE, AggregateId.of(entryId)))
          .events()
          .size();
    }

    @Override
    public void close() {
      projections.close();
      commandBus.close();
      stores.close();
      pool.close();
    }
  }
}
