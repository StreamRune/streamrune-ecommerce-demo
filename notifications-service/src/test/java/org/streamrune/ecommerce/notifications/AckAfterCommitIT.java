package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.net.URL;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;

/**
 * The crash between the commit and the ack: the append commits, the consumer's connection dies
 * before it acks, and the broker delivers the message again. The second delivery appends nothing,
 * since the decider finds the stream, and is acked; one notification, one row.
 *
 * <p>The test runs the service's consumer on a queue of its own, so that the service's running
 * consumer of {@code streamrune.integration} takes no part, with the service's command bus behind
 * it. The first consumer's bus kills the connection right after the bus returns, which is where a
 * process that dies before its ack leaves the message: unacked, and requeued by the broker.
 */
@QuarkusTest
@QuarkusTestResource(NotificationsTestResources.class)
class AckAfterCommitIT {

  @TestHTTPResource("/")
  URL base;

  @Inject CommandBus commandBus;

  @Inject EventStore eventStore;

  @Test
  void aDeliveryWhoseAckIsLostAfterTheCommitIsRecordedOnce() throws Exception {
    String queue = "ack-after-commit-" + UUID.randomUUID();
    String entryId = "entry-crash-" + UUID.randomUUID();
    ConnectionFactory factory = Broker.factory();
    // A dead connection stays dead, as the connection of a process that died.
    factory.setAutomaticRecoveryEnabled(false);

    try (Broker broker = new Broker()) {
      broker.channel().queueDeclare(queue, false, false, false, null);

      Connection crashing = factory.newConnection("crash-before-ack");
      Channel crashingChannel = crashing.createChannel();
      CommandBus crashAfterCommit =
          new CommandBus() {
            @Override
            public <C extends Command> CommandResult execute(C command) {
              CommandResult committed = commandBus.execute(command);
              crashing.abort();
              return committed;
            }
          };
      new IntegrationEventConsumer(crashAfterCommit, Clock.systemUTC(), factory, queue)
          .consume(crashingChannel, queue, () -> {});

      broker.publishTo(queue, entryId, "OrderConfirmed", "{\"orderId\":\"o-crash\"}");

      await().atMost(10, SECONDS).until(() -> !crashing.isOpen());
      assertThat(eventsOf(entryId)).as("the append committed before the ack").isEqualTo(1);
      await()
          .atMost(10, SECONDS)
          .untilAsserted(
              () ->
                  assertThat(broker.channel().messageCount(queue))
                      .as("the unacked message is back in the queue")
                      .isEqualTo(1));

      // The restarted consumer: the message is delivered again, decided as nothing and acked.
      List<Boolean> redelivered = new CopyOnWriteArrayList<>();
      List<Integer> appended = new CopyOnWriteArrayList<>();
      CommandBus counting =
          new CommandBus() {
            @Override
            public <C extends Command> CommandResult execute(C command) {
              CommandResult result = commandBus.execute(command);
              appended.add(result.events().size());
              return result;
            }
          };
      IntegrationEventConsumer restarted =
          new IntegrationEventConsumer(counting, Clock.systemUTC(), factory, queue);
      List<Boolean> handled = new CopyOnWriteArrayList<>();
      try (Connection healthy = factory.newConnection("restarted")) {
        Channel channel = healthy.createChannel();
        channel.basicConsume(
            queue,
            false,
            (tag, delivery) -> {
              redelivered.add(delivery.getEnvelope().isRedeliver());
              restarted.handle(channel, delivery);
              handled.add(true);
            },
            tag -> {});
        await().atMost(10, SECONDS).until(() -> handled.size() == 1);
      }

      assertThat(redelivered).containsExactly(true);
      assertThat(appended).as("the second delivery appended nothing").containsExactly(0);
      assertThat(broker.channel().messageCount(queue))
          .as("acked: closing the consumer's connection returned nothing to the queue")
          .isZero();
      assertThat(eventsOf(entryId)).isEqualTo(1);
      ServiceHttp service = new ServiceHttp(base);
      await().atMost(10, SECONDS).until(() -> !service.received(entryId).isEmpty());
      assertThat(service.received(entryId)).hasSize(1);
      broker.channel().queueDelete(queue);
    }
  }

  private int eventsOf(String entryId) {
    return eventStore
        .load(StreamId.of(NotificationState.TYPE, AggregateId.of(entryId)))
        .events()
        .size();
  }
}
