package org.streamrune.ecommerce.notifications;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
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
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.sqlite.SqliteBackend;

/**
 * The service's pool, event names, decider and projection on one SQLite file, wired by hand as the
 * framework's SQLite guide wires a plain Java application: a fresh {@code SqliteDatabase} on the
 * file at each construction, its instance guard released by {@link #close}. The projection runner
 * is built and not started.
 */
final class HandWiredService implements AutoCloseable {

  static final ProjectionName ROWS = ProjectionName.of(ReceivedNotificationsProjection.NAME);

  final HikariDataSource pool;
  final BackendStores stores;
  final ReadModelStore readModels;
  final EventStore eventStore;
  final VirtualThreadCommandBus commandBus;
  final ReceivedNotificationsProjection projection;
  final MultiProjectionRunner projections;

  HandWiredService(Path file) {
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
    projection = new ReceivedNotificationsProjection(readModels.repository());
    projections =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
            .appendSignal(stores.appendSignal())
            .leadership(stores.leadership(Duration.ofSeconds(30)))
            .register(
                ROWS,
                projection,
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

  /** The runners first, then the bus, then the bundle (releasing the guard), then the pool. */
  @Override
  public void close() {
    projections.close();
    commandBus.close();
    stores.close();
    pool.close();
  }
}
