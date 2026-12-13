package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.net.URL;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;

/**
 * The consumer against a real broker: what the e-shop publishes shows on {@code GET /received}, an
 * entry delivered twice is recorded once, and a message without an entry id is dropped.
 */
@QuarkusTest
@QuarkusTestResource(NotificationsTestResources.class)
class IntegrationEventConsumerIT {

  @TestHTTPResource("/")
  URL base;

  @Inject EventStore eventStore;

  @Inject CommandBus commandBus;

  @Test
  void aPublishedIntegrationEventShowsOnReceived() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.publish("entry-1", "OrderConfirmedIntegrationEvent", "{\"orderId\":\"o-1\"}");
    }

    await().atMost(10, SECONDS).until(() -> !service.received("entry-1").isEmpty());

    List<Map<String, Object>> rows = service.received("entry-1");
    assertThat(rows).hasSize(1);
    Map<String, Object> row = rows.getFirst();
    assertThat(row)
        .containsOnlyKeys("type", "body", "entryId", "receivedAt")
        .containsEntry("type", "OrderConfirmedIntegrationEvent")
        .containsEntry("entryId", "entry-1");
    assertThat((String) row.get("body")).contains("o-1");
    assertThat(Instant.parse((String) row.get("receivedAt"))).isBeforeOrEqualTo(Instant.now());
  }

  @Test
  void anEntryDeliveredTwiceIsRecordedOnce() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.publish("entry-dup", "OrderConfirmedIntegrationEvent", "{\"orderId\":\"o-dup\"}");
      broker.publish("entry-dup", "OrderConfirmedIntegrationEvent", "{\"orderId\":\"o-dup\"}");
      // Published after both: once it shows, the consumer has handled the two before it.
      broker.publish("entry-other", "OrderShippedIntegrationEvent", "{\"orderId\":\"o-other\"}");
    }

    await().atMost(10, SECONDS).until(() -> !service.received("entry-other").isEmpty());

    assertThat(service.received("entry-dup")).hasSize(1);
    assertThat(eventsOf("entry-dup"))
        .as("the second delivery appended nothing: the decider found the stream")
        .isEqualTo(1);
  }

  @Test
  void theNewestAreShownFirst() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.publish("entry-order-1", "OrderConfirmed", "{\"orderId\":\"o-order-1\"}");
      await().atMost(10, SECONDS).until(() -> !service.received("entry-order-1").isEmpty());
      broker.publish("entry-order-2", "OrderShipped", "{\"orderId\":\"o-order-1\"}");
    }
    await().atMost(10, SECONDS).until(() -> !service.received("entry-order-2").isEmpty());

    List<Object> ids = service.received().stream().map(row -> row.get("entryId")).toList();
    assertThat(ids.indexOf("entry-order-2")).isLessThan(ids.indexOf("entry-order-1"));
  }

  @Test
  void aMessageWithoutAnEntryIdIsRejectedAndRecordsNothing() throws Exception {
    assertRejectedForGood(
        "entry-after-no-id",
        new AMQP.BasicProperties.Builder().type("OrderConfirmed").build(),
        "{\"orderId\":\"o-no-id\"}");
  }

  @Test
  void anEntryIdNoAggregateIdCanBeIsRejectedAndRecordsNothing() throws Exception {
    assertRejectedForGood(
        "entry-after-bad-id",
        new AMQP.BasicProperties.Builder().type("OrderConfirmed").messageId("entry\nbad").build(),
        "{\"orderId\":\"o-bad-id\"}");
  }

  @Test
  void aBodyTheEventStoreCannotStoreIsRejectedAndRecordsNothing() throws Exception {
    // U+0000 in a string: the event store refuses it on every delivery, so requeuing it would
    // redeliver it for ever.
    assertRejectedForGood(
        "entry-after-unstorable",
        withEntryId("entry-unstorable"),
        "{\"orderId\":\"o-unstorable\",\"note\":\"a\u0000b\"}");
    assertThat(eventsOf("entry-unstorable")).isZero();
    assertThat(new ServiceHttp(base).received("entry-unstorable")).isEmpty();
  }

  @Test
  void theEntryIdIsTakenFromTheHeaderWhenThereIsNoMessageId() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.sendTo(
          Broker.QUEUE,
          new AMQP.BasicProperties.Builder()
              .type("OrderShipped")
              .headers(Map.of(IntegrationEventConsumer.ENTRY_ID_HEADER, "entry-header-only"))
              .build(),
          "{\"orderId\":\"o-header\"}");
    }

    await().atMost(10, SECONDS).until(() -> !service.received("entry-header-only").isEmpty());
    assertThat(service.received("entry-header-only").getFirst())
        .containsEntry("type", "OrderShipped");
  }

  @Test
  void aBlankTypeIsRecordedAsUnknown() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.publish("entry-blank-type", " ", "{\"orderId\":\"o-blank\"}");
    }

    await().atMost(10, SECONDS).until(() -> !service.received("entry-blank-type").isEmpty());
    assertThat(service.received("entry-blank-type").getFirst()).containsEntry("type", "unknown");
  }

  @Test
  void aQueueDeletedUnderTheConsumerIsDeclaredAndConsumedAgain() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.channel().queueDelete(Broker.QUEUE);

      await().atMost(20, SECONDS).until(() -> consumersOf(broker, Broker.QUEUE) == 1);
      broker.publish("entry-after-delete", "OrderConfirmed", "{\"orderId\":\"o-delete\"}");
    }

    await().atMost(10, SECONDS).until(() -> !service.received("entry-after-delete").isEmpty());
  }

  /**
   * Sends {@code properties} and {@code body} to the service's consumer on a private queue, then a
   * message the consumer records; once that one shows, the first was handled. Closing the
   * consumer's connection returns every unacked message to the queue, so an empty queue then says
   * the first was rejected without requeue, not requeued and delivered again.
   */
  private void assertRejectedForGood(
      String laterEntryId, AMQP.BasicProperties properties, String body) throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    int before = service.received().size();
    try (Broker broker = new Broker();
        PrivateQueue queue = new PrivateQueue(broker, commandBus)) {
      broker.sendTo(queue.name, properties, body);
      broker.sendTo(queue.name, withEntryId(laterEntryId), "{\"orderId\":\"o-later\"}");
      await().atMost(10, SECONDS).until(() -> !service.received(laterEntryId).isEmpty());

      queue.closeConsumer();
      assertThat(broker.channel().messageCount(queue.name))
          .as("rejected without requeue: the message is not back in the queue")
          .isZero();
      broker.channel().queueDelete(queue.name);
    }
    assertThat(service.received()).hasSize(before + 1);
  }

  private static AMQP.BasicProperties withEntryId(String entryId) {
    return new AMQP.BasicProperties.Builder().type("OrderConfirmed").messageId(entryId).build();
  }

  /** The consumers of {@code queue}; 0 while the queue does not exist. */
  private static int consumersOf(Broker broker, String queue) {
    try (Channel channel = broker.channel().getConnection().createChannel()) {
      return channel.queueDeclarePassive(queue).getConsumerCount();
    } catch (Exception missing) {
      // A passive declare of a missing queue closes its channel.
      return 0;
    }
  }

  private int eventsOf(String entryId) {
    return eventStore
        .load(StreamId.of(NotificationState.TYPE, AggregateId.of(entryId)))
        .events()
        .size();
  }
}
