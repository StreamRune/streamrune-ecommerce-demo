package org.streamrune.ecommerce.spring.config;

import static org.mockito.Mockito.mock;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.streamrune.core.AggregateLocker;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.postgres.PostgresAuditStore;
import org.streamrune.postgres.PostgresCommandInbox;
import org.streamrune.postgres.PostgresDeadLetterQueue;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.spring.StreamRuneProperties;
import org.streamrune.test.StoredNamesAssertion;

/**
 * Pins every name the application stores data under: the command names of the command bus (the
 * command inbox, the dead-letter queue and the audit log hold them), the event and snapshot state
 * names of the event type registry ({@code event_stream} and {@code snapshot_store}) and the saga's
 * name ({@code saga_state}, {@code saga_dead_letters}, saga keys and correlation ids). Rows already
 * stored carry these names, so a rename that changed one would leave them unread; the test fails
 * first and names the line that keeps the stored name.
 *
 * <p>The names are committed in {@code src/test/resources/stored-names.txt}. The command bus is the
 * one {@link StreamRuneConfig#commandBus} builds, the bean method of the running application, with
 * its registrations and any names given to its builder; its stores are not used, because naming a
 * command reads nothing.
 */
class StoredNamesTest {

  private static final Path NAMES = Path.of("src/test/resources/stored-names.txt");

  @Test
  void every_stored_name_is_kept() {
    StreamRuneConfig config = new StreamRuneConfig();
    EventTypeRegistry eventTypes = config.eventTypeRegistry();
    StreamRuneProperties properties =
        new Binder(new MapConfigurationPropertySource(Map.of()))
            .bindOrCreate("streamrune", StreamRuneProperties.class);
    OrderFulfillmentSaga saga = new OrderFulfillmentSaga();
    try (VirtualThreadCommandBus commandBus =
        config.commandBus(
            mock(EventStore.class),
            eventTypes,
            config.validationInterceptor(),
            config.authInterceptor(config.userRoleResolver()),
            config.auditInterceptor(mock(PostgresAuditStore.class)),
            config.circuitBreaker(),
            mock(PostgresCommandInbox.class),
            mock(PostgresDeadLetterQueue.class),
            mock(PostgresCryptoEngine.class),
            mock(AggregateLocker.class),
            properties,
            StreamRuneTracing.NOOP,
            Duration.ZERO)) {
      StoredNamesAssertion.of(NAMES)
          .commands(commandBus.commandTypes())
          .events(eventTypes)
          .sagas(List.of(saga))
          .timeoutDeciders(List.of(saga))
          .assertMatches();
    }
  }
}
