package org.streamrune.ecommerce.notifications;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

/**
 * The test's own connection to the broker the service consumes from: it publishes as the e-shop's
 * outbox publisher does, to the {@code streamrune.events} exchange with the routing key {@code
 * integration.event}, the entry id in {@code messageId} and in the {@code X-Outbox-Entry-Id}
 * header.
 */
final class Broker implements AutoCloseable {

  static final String QUEUE = "streamrune.integration";

  private final Connection connection;
  private final Channel channel;

  Broker() throws Exception {
    connection = factory().newConnection("notifications-test");
    channel = connection.createChannel();
    // The service declares the same topology once it is connected; declaring it here too lets a
    // test publish before that without the broker dropping the message.
    IntegrationEventConsumer.declareTopology(channel, QUEUE);
  }

  /** A connection factory on the test broker, from the service's configuration. */
  static ConnectionFactory factory() {
    Config config = ConfigProvider.getConfig();
    return IntegrationEventConsumer.connectionFactory(
        config.getValue("rabbitmq.host", String.class),
        config.getValue("rabbitmq.port", Integer.class),
        config.getValue("rabbitmq.username", String.class),
        config.getValue("rabbitmq.password", String.class));
  }

  /** Publishes as the e-shop does: the entry id as messageId and in the header. */
  void publish(String entryId, String type, String body) throws Exception {
    Map<String, Object> headers = new HashMap<>();
    headers.put(IntegrationEventConsumer.ENTRY_ID_HEADER, entryId);
    send(
        "streamrune.events",
        "integration.event",
        new AMQP.BasicProperties.Builder()
            .type(type)
            .messageId(entryId)
            .contentType("application/json")
            .headers(headers)
            .build(),
        body);
  }

  /** Publishes a message that names no entry id. */
  void publishWithoutEntryId(String type, String body) throws Exception {
    send(
        "streamrune.events",
        "integration.event",
        new AMQP.BasicProperties.Builder().type(type).contentType("application/json").build(),
        body);
  }

  /** Publishes as the e-shop does, straight to {@code queue} (the default exchange). */
  void publishTo(String queue, String entryId, String type, String body) throws Exception {
    send(
        "",
        queue,
        new AMQP.BasicProperties.Builder()
            .type(type)
            .messageId(entryId)
            .contentType("application/json")
            .build(),
        body);
  }

  Channel channel() {
    return channel;
  }

  private void send(
      String exchange, String routingKey, AMQP.BasicProperties properties, String body)
      throws Exception {
    channel.basicPublish(exchange, routingKey, properties, body.getBytes(StandardCharsets.UTF_8));
  }

  @Override
  public void close() throws Exception {
    connection.close();
  }
}
