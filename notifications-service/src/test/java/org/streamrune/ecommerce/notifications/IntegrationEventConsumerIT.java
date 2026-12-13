package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.net.URL;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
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
    ServiceHttp service = new ServiceHttp(base);
    int before = service.received().size();
    try (Broker broker = new Broker()) {
      broker.publishWithoutEntryId("OrderConfirmed", "{\"orderId\":\"o-no-id\"}");
      // Published after it: once this shows, the consumer has handled the message before it.
      broker.publish("entry-after-no-id", "OrderConfirmed", "{\"orderId\":\"o-after\"}");
      await().atMost(10, SECONDS).until(() -> !service.received("entry-after-no-id").isEmpty());

      assertThat(service.received()).hasSize(before + 1);
      assertThat(service.received().toString()).doesNotContain("o-no-id");
      assertThat(broker.channel().messageCount(Broker.QUEUE))
          .as("rejected without requeue: the message is not back in the queue")
          .isZero();
    }
  }

  private int eventsOf(String entryId) {
    return eventStore
        .load(StreamId.of(NotificationState.TYPE, AggregateId.of(entryId)))
        .events()
        .size();
  }
}
