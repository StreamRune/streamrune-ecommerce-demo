package org.streamrune.ecommerce.notifications;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.BeforeDestroyed;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.Reception;
import jakarta.inject.Inject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeoutException;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.ecommerce.notifications.NotificationCommand.RecordNotification;

/**
 * Consumes the integration events the e-shop's outbox publishes to RabbitMQ and records each one as
 * a notification: the append commits first, the ack follows.
 *
 * <p><b>Ack after commit.</b> Each delivery is handled in this order: the command bus appends the
 * notification (its commit is the end of {@link CommandBus#execute}), then {@code basicAck}. A
 * failed append is answered with {@code basicNack} and requeue after a pause of {@value
 * #REQUEUE_DELAY_MILLIS} ms, so the broker delivers the message again. A crash at any point
 * converges on one notification: before the commit, the unacked message is delivered again and
 * appended then; after the commit and before the ack, it is delivered again and the decider finds
 * the stream and appends nothing ({@link NotificationDecider}).
 *
 * <p><b>A refusal for good is not requeued.</b> A command the framework refuses as a permanent
 * rejection ({@link CommandFailureClassification#isPermanentRejection}) is refused the same way on
 * every delivery: a body the event store cannot store ({@code UnstorableValueException}, a string
 * holding U+0000 for one), or another invalid input. It is logged at {@code ERROR} and rejected
 * without requeue, as a message without an entry id is.
 *
 * <p><b>The entry id</b> is the AMQP {@code messageId}, or the {@code X-Outbox-Entry-Id} header
 * when there is none; the e-shop sets both. A message with neither, or with an id no aggregate id
 * can be, is logged at {@code ERROR} and rejected without requeue: an id made up here would merge
 * unrelated messages into one notification.
 *
 * <p><b>The connection</b> is opened when the application starts, and tried again every {@value
 * #RECONNECT_SECONDS} seconds while the broker cannot be reached. Once open, the client's automatic
 * recovery (its default, set explicitly) reconnects it and restores the channel, the topology it
 * declared and the consumer; the service logs the loss and the recovery. Recovery does not cover a
 * consumer the broker cancels, for example when the queue is deleted: the service then opens a new
 * connection, declares the queue again and consumes it.
 */
@ApplicationScoped
public class IntegrationEventConsumer {

  private static final Logger LOG = LoggerFactory.getLogger(IntegrationEventConsumer.class);

  /** The e-shop's topology, declared with the same arguments as the e-shop declares it. */
  static final String EXCHANGE = "streamrune.events";

  static final String BINDING = "integration.#";

  static final String ENTRY_ID_HEADER = "X-Outbox-Entry-Id";

  /** Unacked deliveries the broker sends ahead; they are handled one after another. */
  static final int PREFETCH = 10;

  static final long REQUEUE_DELAY_MILLIS = 1000;

  static final int RECONNECT_SECONDS = 5;

  /** The client-provided name of the connection, shown in the RabbitMQ management UI. */
  static final String CONNECTION_NAME = "notifications-service";

  private final CommandBus commandBus;
  private final Clock clock;
  private final ConnectionFactory factory;
  private final String queue;

  private Connection connection;
  private Thread connector;
  private boolean stopped;

  @Inject
  IntegrationEventConsumer(
      CommandBus commandBus,
      @ConfigProperty(name = "rabbitmq.host") String host,
      @ConfigProperty(name = "rabbitmq.port") int port,
      @ConfigProperty(name = "rabbitmq.username") String username,
      @ConfigProperty(name = "rabbitmq.password") String password,
      @ConfigProperty(name = "app.integration.queue") String queue) {
    this(commandBus, Clock.systemUTC(), connectionFactory(host, port, username, password), queue);
  }

  IntegrationEventConsumer(
      CommandBus commandBus, Clock clock, ConnectionFactory factory, String queue) {
    this.commandBus = commandBus;
    this.clock = clock;
    this.factory = factory;
    this.queue = queue;
  }

  static ConnectionFactory connectionFactory(
      String host, int port, String username, String password) {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(host);
    factory.setPort(port);
    factory.setUsername(username);
    factory.setPassword(password);
    factory.setAutomaticRecoveryEnabled(true);
    return factory;
  }

  /**
   * Connects once the integration has started the command bus and the projection runner, whose
   * startup observers run before this one (default priority).
   */
  void start(@Observes StartupEvent event) {
    synchronized (this) {
      connector = Thread.ofVirtual().name("notifications-amqp-connect").start(this::connect);
    }
  }

  /**
   * Stops consuming before the integration closes the command bus, whose shutdown observer runs
   * after this one. Also called when the container is destroyed after a refused start; it is
   * idempotent.
   */
  void stop(@Observes ShutdownEvent event) {
    stop();
  }

  void stopOnDestroy(
      @Observes(notifyObserver = Reception.IF_EXISTS) @BeforeDestroyed(ApplicationScoped.class)
          Object event) {
    stop();
  }

  private void stop() {
    Connection open;
    synchronized (this) {
      stopped = true;
      if (connector != null) {
        connector.interrupt();
      }
      open = connection;
      connection = null;
    }
    if (open != null) {
      try {
        open.close();
      } catch (IOException | RuntimeException e) {
        LOG.warn("Closing the RabbitMQ connection failed", e);
      }
    }
  }

  private void connect() {
    while (true) {
      synchronized (this) {
        if (stopped) {
          return;
        }
      }
      Connection opened = null;
      try {
        opened = factory.newConnection(CONNECTION_NAME);
        watch(opened);
        Channel channel = opened.createChannel();
        declareTopology(channel, queue);
        synchronized (this) {
          if (stopped) {
            opened.close();
            return;
          }
          connection = opened;
        }
        consume(channel, queue, this::consumeAgain);
        LOG.info("Consuming integration events from queue {}", queue);
        return;
      } catch (IOException | TimeoutException | RuntimeException e) {
        LOG.warn(
            "Cannot consume from RabbitMQ at {}:{}; trying again in {} s: {}",
            factory.getHost(),
            factory.getPort(),
            RECONNECT_SECONDS,
            e.toString());
        closeQuietly(opened);
      }
      try {
        Thread.sleep(Duration.ofSeconds(RECONNECT_SECONDS));
      } catch (InterruptedException e) {
        return;
      }
    }
  }

  /** Logs a connection lost and recovered; the client's own log has only its stack traces. */
  private void watch(Connection opened) {
    opened.addShutdownListener(
        cause -> {
          if (!cause.isInitiatedByApplication()) {
            LOG.warn("Lost the RabbitMQ connection; the client reconnects: {}", cause.getMessage());
          }
        });
    if (opened instanceof Recoverable recoverable) {
      recoverable.addRecoveryListener(
          new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recovered) {
              LOG.info("Reconnected to RabbitMQ; consuming queue {} again", queue);
            }

            @Override
            public void handleRecoveryStarted(Recoverable recovering) {}
          });
    }
  }

  /**
   * The broker cancelled the consumer, which the client's recovery does not restore: drops the
   * connection and connects again, which declares the queue and consumes it.
   */
  private void consumeAgain() {
    LOG.error(
        "The broker cancelled the consumer of queue {}; connecting again to declare and consume it",
        queue);
    synchronized (this) {
      if (stopped) {
        return;
      }
      Connection cancelled = connection;
      connection = null;
      connector =
          Thread.ofVirtual()
              .name("notifications-amqp-connect")
              .start(
                  () -> {
                    closeQuietly(cancelled);
                    connect();
                  });
    }
  }

  /** The exchange, the durable queue and the binding, as the e-shop's publisher declares them. */
  static void declareTopology(Channel channel, String queue) throws IOException {
    channel.exchangeDeclare(EXCHANGE, "topic", /* durable= */ true);
    channel.queueDeclare(
        queue, /* durable= */ true, /* exclusive= */ false, /* autoDelete= */ false, null);
    channel.queueBind(queue, EXCHANGE, BINDING);
  }

  /**
   * Consumes {@code queue} on {@code channel} with manual acks; {@code onCancel} runs when the
   * broker cancels the consumer.
   */
  void consume(Channel channel, String queue, Runnable onCancel) throws IOException {
    channel.basicQos(PREFETCH);
    channel.basicConsume(
        queue,
        /* autoAck= */ false,
        (tag, delivery) -> handle(channel, delivery),
        tag -> onCancel.run());
  }

  /** Records one delivery, then acks it; see the class description for the order. */
  void handle(Channel channel, Delivery delivery) {
    long tag = delivery.getEnvelope().getDeliveryTag();
    AMQP.BasicProperties properties = delivery.getProperties();
    String type =
        properties.getType() == null || properties.getType().isBlank()
            ? "unknown"
            : properties.getType();
    // For the log only: the type is the sender's text, and a line break in it would forge a line.
    String loggedType = LogSanitizer.sanitizeForLog(type);
    String entryId = entryId(properties);
    try {
      if (entryId == null) {
        LOG.error(
            "Rejected an integration event of type {} without an entry id: it has no messageId"
                + " and no {} header",
            loggedType,
            ENTRY_ID_HEADER);
        channel.basicReject(tag, /* requeue= */ false);
        return;
      }
      try {
        AggregateId.of(entryId);
      } catch (IllegalArgumentException e) {
        LOG.error("Rejected an integration event of type {}: {}", loggedType, e.getMessage());
        channel.basicReject(tag, /* requeue= */ false);
        return;
      }
      String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
      var command =
          new RecordNotification(
              entryId, type, body, clock.instant().truncatedTo(ChronoUnit.MICROS));
      CommandBus.CommandResult result;
      try {
        result = commandBus.execute(command);
      } catch (RuntimeException e) {
        if (CommandFailureClassification.isPermanentRejection(e)) {
          // Refused for good: every redelivery is refused the same way.
          LOG.error(
              "Rejected entry {} of type {}: {}: {}",
              entryId,
              loggedType,
              e.getClass().getSimpleName(),
              e.getMessage());
          channel.basicReject(tag, /* requeue= */ false);
          return;
        }
        LOG.warn("Recording entry {} failed; the broker delivers it again", entryId, e);
        pause();
        channel.basicNack(tag, /* multiple= */ false, /* requeue= */ true);
        return;
      }
      channel.basicAck(tag, /* multiple= */ false);
      if (result.events().isEmpty()) {
        LOG.info("Entry {} of type {} is recorded already; acked again", entryId, loggedType);
      } else {
        LOG.info("Received integration event type={} entryId={}", loggedType, entryId);
      }
    } catch (IOException | RuntimeException e) {
      // The channel is gone: the broker requeues every unacked delivery of it and delivers it
      // again, on the recovered channel or to the next consumer.
      LOG.warn(
          "Could not answer the delivery of entry {}; the broker delivers it again", entryId, e);
    }
  }

  /** The {@code messageId}, else the {@code X-Outbox-Entry-Id} header; {@code null} when blank. */
  static String entryId(AMQP.BasicProperties properties) {
    String messageId = properties.getMessageId();
    if (messageId != null && !messageId.isBlank()) {
      return messageId;
    }
    Object header =
        properties.getHeaders() == null ? null : properties.getHeaders().get(ENTRY_ID_HEADER);
    if (header != null && !header.toString().isBlank()) {
      return header.toString();
    }
    return null;
  }

  private static void pause() {
    try {
      Thread.sleep(REQUEUE_DELAY_MILLIS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void closeQuietly(Connection connection) {
    if (connection != null) {
      try {
        connection.abort();
      } catch (RuntimeException ignored) {
        // already gone
      }
    }
  }
}
