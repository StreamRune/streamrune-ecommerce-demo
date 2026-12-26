package org.streamrune.ecommerce.projections;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.domain.customer.CustomerEvent;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.queries.dto.CustomerView;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * {@code CustomerProjection} registered {@code TRANSACTIONAL_LOCAL}: every write it makes inside
 * {@code process}, the forget's delete included, goes into the batch's transaction. A delete that
 * bypassed it would run outside the transaction: it would miss a row the same batch inserts, so a
 * forgotten customer's row would survive the forget, and on PostgreSQL it would wait forever on the
 * row lock of a row the same batch updates.
 */
class CustomerProjectionTransactionalTest {

  private static final ProjectionName CUSTOMERS = ProjectionName.of("customers");
  private static final StreamId STREAM = StreamId.of(CustomerState.TYPE, AggregateId.of("c-1"));

  private final InMemoryProjectionRepository processor = new InMemoryProjectionRepository();
  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder()
              .registerEvent(CustomerEvent.CustomerRegistered.class)
              .registerEvent(CustomerEvent.ProfileUpdated.class)
              .registerEvent(CustomerEvent.DataExportRequested.class)
              .registerEvent(CustomerEvent.CustomerForgotten.class)
              .build(),
          new InMemoryCryptoEngine());

  private static EventEnvelope envelope(long version, DomainEvent event) {
    return new EventEnvelope(
        GlobalOffset.initial(),
        STREAM,
        new Version(version),
        new EventType(event.getClass().getSimpleName()),
        event,
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            CorrelationId.of("c-" + version),
            null,
            null,
            Instant.now()));
  }

  private static CustomerEvent.CustomerRegistered registered() {
    return new CustomerEvent.CustomerRegistered(
        "c-1", "Ada", "ada@example.com", "1 Main St", "555-0100");
  }

  /**
   * Runs the projection as the apps do, in a {@link MultiProjectionRunner} whose processor is the
   * projection's store, until its checkpoint reaches {@code head}.
   */
  private void runUpTo(GlobalOffset head) {
    try (var runner =
        MultiProjectionRunner.builder()
            .eventStore(events)
            .offsetStore(processor)
            .atomicProcessor(processor)
            .register(CUSTOMERS, new CustomerProjection(processor), TRANSACTIONAL_LOCAL)
            .build()) {
      runner.start();
      await()
          .atMost(Duration.ofSeconds(10))
          .pollInterval(Duration.ofMillis(10))
          .untilAsserted(() -> assertEquals(head, processor.committedOffset(CUSTOMERS)));
    }
  }

  @Test
  void registerAndForgetInOneBatch_leaveNoRow() {
    events.append(
        STREAM,
        List.of(envelope(1, registered()), envelope(2, new CustomerEvent.CustomerForgotten("c-1"))),
        new Version(0));

    runUpTo(GlobalOffset.of(2));

    assertTrue(
        processor.findById(CUSTOMERS, "c-1", CustomerView.class).isEmpty(),
        "the forget in the same batch deletes the row the batch inserted");
  }

  @Test
  void updateAndForgetInOneBatch_overACommittedRow_leaveNoRow() {
    events.append(STREAM, List.of(envelope(1, registered())), new Version(0));
    runUpTo(GlobalOffset.of(1));
    assertTrue(processor.findById(CUSTOMERS, "c-1", CustomerView.class).isPresent());

    events.append(
        STREAM,
        List.of(
            envelope(
                2,
                new CustomerEvent.ProfileUpdated(
                    "c-1", "Ada L.", "ada@example.com", "2 Main St", "555-0101")),
            envelope(3, new CustomerEvent.CustomerForgotten("c-1"))),
        new Version(1));
    runUpTo(GlobalOffset.of(3));

    assertTrue(
        processor.findById(CUSTOMERS, "c-1", CustomerView.class).isEmpty(),
        "the forget in the same batch deletes the row the batch updated");
  }
}
