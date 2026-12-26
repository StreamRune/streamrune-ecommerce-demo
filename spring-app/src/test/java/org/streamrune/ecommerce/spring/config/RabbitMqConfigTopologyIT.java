package org.streamrune.ecommerce.spring.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.rabbitmq.autoconfigure.RabbitProperties;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;
import org.streamrune.ecommerce.commands.integration.LazyRabbitMqOutboxPublisher;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

/**
 * The outbox publisher's own connection declares the integration topology, so its first publish
 * works on a broker where nothing else has declared the exchange, the queue or the binding yet.
 *
 * <p>Spring AMQP declares the topology beans only when its own connection is first opened, and the
 * application may publish before anything opens it. Until the exchange exists, no entry can be
 * delivered. The test runs the configuration's publisher bean method directly against a fresh
 * broker, without a Spring context and therefore without Spring AMQP's declarations. The publisher
 * connects on that first publish, and its in-flight horizon is the one the outbox relay validated
 * at startup.
 */
@Testcontainers
class RabbitMqConfigTopologyIT {

  @Container static final RabbitMQContainer BROKER = new RabbitMQContainer("rabbitmq:3-management");

  @Test
  void theFirstPublishOnAFreshBrokerIsConfirmedAndRoutedToTheIntegrationQueue() throws Exception {
    RabbitProperties rabbit = new RabbitProperties();
    rabbit.setHost(BROKER.getHost());
    rabbit.setPort(BROKER.getAmqpPort());
    rabbit.setUsername(BROKER.getAdminUsername());
    rabbit.setPassword(BROKER.getAdminPassword());
    RabbitMqConfig config = new RabbitMqConfig();

    try (LazyRabbitMqOutboxPublisher publisher = config.outboxPublisher(rabbit)) {
      Duration horizonBeforeConnecting = publisher.inFlightHorizon();
      assertThat(publisher.isConnected()).isFalse();
      // Returns only when the broker confirmed the message and routed it to a queue.
      publisher.publish(
          OutboxEntry.pending(
              OutboxEntryId.of("topology-entry-1"),
              "{\"orderId\":\"topology-ord-1\"}",
              "OrderConfirmed",
              StreamId.of(OrderState.TYPE, AggregateId.of("topology-ord-1"))));
      assertThat(publisher.isConnected()).isTrue();
      assertThat(horizonBeforeConnecting).isEqualTo(Duration.ofSeconds(60));
    }

    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(BROKER.getHost());
    factory.setPort(BROKER.getAmqpPort());
    factory.setUsername(BROKER.getAdminUsername());
    factory.setPassword(BROKER.getAdminPassword());
    try (Connection consumerConnection = factory.newConnection();
        Channel channel = consumerConnection.createChannel()) {
      GetResponse message = channel.basicGet(RabbitMqConfig.QUEUE, true);
      assertThat(message).as("the published entry waits in the integration queue").isNotNull();
      assertThat(new String(message.getBody(), StandardCharsets.UTF_8)).contains("topology-ord-1");
    }
  }

  /**
   * The broker closes the publisher's channel, and leaves its connection open, when a message goes
   * to an exchange that does not exist. The client's recovery does not reopen such a channel. The
   * publisher opens a new one, so the entries are delivered once the exchange is back, without a
   * restart of the application.
   */
  @Test
  void aChannelTheBrokerClosedIsReplaced_soThePublisherDeliversOnceTheExchangeIsBack()
      throws Exception {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(BROKER.getHost());
    factory.setPort(BROKER.getAmqpPort());
    factory.setUsername(BROKER.getAdminUsername());
    factory.setPassword(BROKER.getAdminPassword());
    RabbitProperties rabbit = new RabbitProperties();
    rabbit.setHost(BROKER.getHost());
    rabbit.setPort(BROKER.getAmqpPort());
    rabbit.setUsername(BROKER.getAdminUsername());
    rabbit.setPassword(BROKER.getAdminPassword());

    try (LazyRabbitMqOutboxPublisher publisher = new RabbitMqConfig().outboxPublisher(rabbit);
        Connection admin = factory.newConnection();
        Channel channel = admin.createChannel()) {
      publisher.publish(entry("closed-channel-1"));

      channel.exchangeDelete(RabbitMqConfig.EXCHANGE);
      OutboxEntry refused = entry("closed-channel-2");
      OutboxPublisher.BatchResult result =
          publisher.publishBatch(
              List.of(refused), Instant.now().plusSeconds(30), OutboxEntrySpans.NONE);
      assertThat(result.confirmed()).as("there is no exchange to publish to").isEmpty();

      RabbitMqConfig.declareTopology(channel);
      result =
          publisher.publishBatch(
              List.of(refused), Instant.now().plusSeconds(30), OutboxEntrySpans.NONE);
      assertThat(result.failed()).isEmpty();
      assertThat(result.confirmed()).containsExactly(refused.id());
      assertThat(channel.queuePurge(RabbitMqConfig.QUEUE).getMessageCount()).isEqualTo(2);
    }
  }

  private static OutboxEntry entry(String id) {
    return OutboxEntry.pending(
        OutboxEntryId.of(id),
        "{\"orderId\":\"" + id + "\"}",
        "OrderConfirmed",
        StreamId.of(OrderState.TYPE, AggregateId.of(id)));
  }

  /**
   * A topology the broker refuses — here a declaration that fails — is reported as what it is: the
   * broker answered, and the publisher could not prepare its channel. The entry fails as a
   * transport failure, as an unreachable broker does, and nothing is published.
   */
  @Test
  void aTopologyThatCannotBeDeclaredIsReportedAsSuch() {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(BROKER.getHost());
    factory.setPort(BROKER.getAmqpPort());
    factory.setUsername(BROKER.getAdminUsername());
    factory.setPassword(BROKER.getAdminPassword());
    try (var publisher =
        new LazyRabbitMqOutboxPublisher(
            factory,
            "topology-refused",
            channel -> {
              throw new IOException("PRECONDITION_FAILED - inequivalent arg 'durable'");
            },
            RabbitMqConfig.EXCHANGE,
            RabbitMqConfig.ROUTING_KEY,
            Duration.ofSeconds(30))) {
      OutboxPublisher.BatchResult result =
          publisher.publishBatch(
              List.of(
                  OutboxEntry.pending(
                      OutboxEntryId.of("topology-entry-2"),
                      "{\"orderId\":\"topology-ord-2\"}",
                      "OrderConfirmed",
                      StreamId.of(OrderState.TYPE, AggregateId.of("topology-ord-2")))),
              Instant.now().plusSeconds(30),
              OutboxEntrySpans.NONE);

      Exception failure = result.failed().get(OutboxEntryId.of("topology-entry-2"));
      assertThat(failure)
          .hasMessageContaining(
              "is connected, but the outbox publisher could not declare the topology")
          .hasMessageContaining("PRECONDITION_FAILED")
          .hasMessageNotContaining("not reachable");
      assertThat(publisher.classifyFailure(failure))
          .isEqualTo(OutboxPublisher.FailureKind.TRANSPORT);
      assertThat(publisher.isConnected()).isFalse();
    }
  }
}
