package org.streamrune.ecommerce.notifications;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.time.Clock;
import java.util.UUID;
import org.streamrune.core.CommandBus;

/**
 * The service's consumer, on a queue of its own and a connection of the test's, with the service's
 * command bus behind it. The service's running consumer of {@code streamrune.integration} takes no
 * part, so what the queue holds after {@link #closeConsumer} is exactly what this consumer requeued
 * or left unacked: a message it rejected for good is gone, one it requeued is back.
 */
final class PrivateQueue implements AutoCloseable {

  final String name = "notifications-test-" + UUID.randomUUID();

  private final Connection connection;

  PrivateQueue(Broker broker, CommandBus commandBus) throws Exception {
    broker.channel().queueDeclare(name, false, false, false, null);
    ConnectionFactory factory = Broker.factory();
    factory.setAutomaticRecoveryEnabled(false);
    connection = factory.newConnection("private-queue");
    Channel channel = connection.createChannel();
    new IntegrationEventConsumer(commandBus, Clock.systemUTC(), factory, name)
        .consume(channel, name, () -> {});
  }

  /** Closes the consumer's connection: the broker requeues whatever it left unacked. */
  void closeConsumer() throws Exception {
    if (connection.isOpen()) {
      connection.close();
    }
  }

  @Override
  public void close() throws Exception {
    closeConsumer();
  }
}
