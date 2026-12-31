package org.streamrune.ecommerce.quarkus;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.http.ContentType;
import io.restassured.path.json.JsonPath;
import jakarta.inject.Inject;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.streamrune.ecommerce.quarkus.config.RabbitMqProducer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

/**
 * The Quarkus app starts and serves commands while RabbitMQ is down, and its outbox drains once the
 * broker answers.
 *
 * <p>The profile gives the app the outbox and a broker port nothing listens on, so every connection
 * to it is refused; the app of this profile has its own PostgreSQL ({@link PostgresTestResource}).
 * The app must answer {@code /q/health} with {@code UP} and accept a command whose event the outbox
 * carries. The entry stays {@code PENDING}: the relay's attempt fails as a transport failure,
 * recorded in {@code last_error} and not counted in {@code attempts}, the relay reads {@code
 * DEGRADED} while the check stays {@code UP}, and {@code streamrune.outbox.pending} counts the
 * entry. Then RabbitMQ starts on that very port, and the entry is delivered and reaches the queue
 * once. The store counts the delivery itself as the entry's one attempt; a refused attempt counted
 * against the entry would show above it.
 *
 * <p>The relay retries a transport failure on a backoff that grows towards 60 seconds while the
 * failures last, so the delivery after the broker starts waits for the entry's next attempt, which
 * the test allows for.
 *
 * <p>The app starts without the dead-letter retry runner's warning that its command bus answers a
 * keyed command that fails again under its key by another policy or inbox window than the runner
 * replays by ({@link #RUNNER_AND_BUS_DIFFER}): the runner takes the {@code
 * streamrune.dead-letter.*} policy the framework builds the bus with. The profile writes the app's
 * log to {@link #STARTUP_LOG} as well, which the file handler starts afresh when the app boots.
 *
 * <p>The app logs the framework's startup line for the order-fulfillment saga ({@link
 * #SAGA_PARALLELISM_LINE}), and its saga steps fit the application's pool: neither the warning that
 * they can hold more than half of it nor the refusal of the start ({@link #SAGA_BUDGET_EXCEEDED})
 * is logged. The line names the saga's subscription: the app builds it in a {@code StartupEvent}
 * observer at the default priority, which runs before the framework's check.
 */
@QuarkusTest
@QuarkusTestResource(PostgresTestResource.class)
@TestProfile(OutboxBrokerDownStartupIT.BrokerDownProfile.class)
class OutboxBrokerDownStartupIT {

  /** How the framework's warning that the retry runner and its command bus differ begins. */
  private static final String RUNNER_AND_BUS_DIFFER =
      "DeadLetterRetryRunner replays by maxRetries=";

  /**
   * The framework's startup line for the order-fulfillment saga: the subscription it is delivered
   * through, the default parallelism of 4, which the integration binds as {@code
   * streamrune.saga.parallelism}, and one connection of the application's pool per step, since the
   * aggregate locker has a pool of its own.
   */
  private static final String SAGA_PARALLELISM_LINE =
      "StreamRune: saga type order-fulfillment"
          + " (subscription 'order-fulfillment-saga'): parallelism 4"
          + " (streamrune.saga.parallelism); its steps hold up to 4 connections at once";

  /**
   * How the framework's warning that the saga steps can hold more than half the application's pool
   * begins, and its refusal of a start whose aggregate locks can take all of it.
   */
  private static final String SAGA_BUDGET_EXCEEDED = "StreamRune: saga steps can hold up to";

  /** The log of the app of this profile, from its start. */
  private static final Path STARTUP_LOG = Path.of("build", "broker-down-startup.log");

  /**
   * The outbox on, its relay polling every 500 ms, a broker port nothing listens on, and the log in
   * a file as well.
   */
  public static class BrokerDownProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "streamrune.outbox.enabled", "true",
          "streamrune.outbox.flush-interval", "500ms",
          "rabbitmq.host", "localhost",
          "rabbitmq.port", String.valueOf(freePort()),
          "quarkus.log.file.enabled", "true",
          "quarkus.log.file.path", STARTUP_LOG.toString());
    }
  }

  @ConfigProperty(name = "rabbitmq.port")
  int brokerPort;

  @Inject DataSource dataSource;

  @Inject MeterRegistry meters;

  private RabbitMQContainer rabbit;

  @AfterEach
  void stopBroker() {
    if (rabbit != null) {
      rabbit.stop();
    }
  }

  @Test
  void theAppServesWithoutTheBrokerAndDeliversTheOutboxOnceTheBrokerAnswers() throws Exception {
    rabbit = new RabbitOnPort(brokerPort);

    given().when().get("/q/health").then().statusCode(200);
    assertThat(Files.readString(STARTUP_LOG))
        .as("the retry runner and the command bus answer a keyed re-send by the same rules")
        .contains("Installed features")
        .doesNotContain(RUNNER_AND_BUS_DIFFER)
        .as("the saga's parallelism and the connections its steps hold, within the pool")
        .contains(SAGA_PARALLELISM_LINE)
        .doesNotContain(SAGA_BUDGET_EXCEEDED);

    String productId = "q-broker-down-" + System.nanoTime();
    given()
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .contentType(ContentType.JSON)
        .body(
            """
            {"productId": "%s", "name": "Lamp", "description": "while the broker is down",
             "category": "Home", "price": 20.00}"""
                .formatted(productId))
        .when()
        .post("/api/products")
        .then()
        .statusCode(200);

    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              OutboxRow row = outboxRow(productId);
              assertThat(row).as("the product's outbox entry").isNotNull();
              assertThat(row.status()).isEqualTo("PENDING");
              assertThat(row.lastError())
                  .as("the relay tried and the broker was not there")
                  .contains("RabbitMQ is not reachable at localhost:" + brokerPort)
                  .contains("Connection refused");
              assertThat(row.attempts()).as("a transport failure is not counted").isZero();
            });

    JsonPath health = given().when().get("/q/health").then().statusCode(200).extract().jsonPath();
    assertThat(health.getString("status")).isEqualTo("UP");
    Map<String, Object> streamRune = streamRuneCheck(health);
    assertThat(streamRune).containsEntry("status", "UP");
    assertThat(streamRune.get("data"))
        .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
        .containsEntry("relay.outbox-relay.status", "DEGRADED")
        .containsEntry(
            "relay.outbox-relay.deliveries",
            "the last batch failed on the transport; its entries wait")
        .containsEntry("relay.outbox-relay.alive", true)
        .containsEntry("relay.outbox-relay.consecutiveFailures", 0);
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () -> {
              Gauge pending = meters.find("streamrune.outbox.pending").gauge();
              assertThat(pending).as("the backlog gauge").isNotNull();
              assertThat(pending.value())
                  .as("the backlog gauge counts the waiting entry")
                  .isGreaterThanOrEqualTo(1);
            });

    rabbit.start();

    await()
        .atMost(Duration.ofSeconds(120))
        .pollInterval(Duration.ofMillis(500))
        .untilAsserted(() -> assertThat(outboxRow(productId).status()).isEqualTo("DELIVERED"));
    OutboxRow delivered = outboxRow(productId);
    assertThat(delivered.attempts())
        .as("the delivery is the one attempt counted; none of the refused ones is")
        .isEqualTo(1);

    assertThat(messagesWithId(delivered.entryId()))
        .as("the broker received the entry once")
        .isEqualTo(1);
    JsonPath recovered =
        given().when().get("/q/health").then().statusCode(200).extract().jsonPath();
    assertThat(streamRuneCheck(recovered).get("data"))
        .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
        .as("a delivery ends the degraded state")
        .containsEntry("relay.outbox-relay.status", "UP")
        .doesNotContainKey("relay.outbox-relay.deliveries");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> streamRuneCheck(JsonPath health) {
    List<Map<String, Object>> checks = health.getList("checks");
    return checks.stream()
        .filter(check -> "streamrune".equals(check.get("name")))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no streamrune check in " + health.prettify()));
  }

  private record OutboxRow(String entryId, String status, int attempts, String lastError) {}

  /**
   * The outbox entry of the product's {@code ProductCreated}, or {@code null} while there is none.
   */
  private OutboxRow outboxRow(String productId) throws Exception {
    try (var conn = dataSource.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT entry_id, status, attempts, last_error FROM outbox_events"
                    + " WHERE aggregate_type = 'product' AND aggregate_id = ?"
                    + " AND payload_type = 'ProductCreated'")) {
      ps.setString(1, productId);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next()
            ? new OutboxRow(
                rs.getString("entry_id"),
                rs.getString("status"),
                rs.getInt("attempts"),
                rs.getString("last_error"))
            : null;
      }
    }
  }

  /** Takes every message off the integration queue and counts those with this message id. */
  private int messagesWithId(String messageId) throws Exception {
    var factory = new ConnectionFactory();
    factory.setHost(rabbit.getHost());
    factory.setPort(rabbit.getAmqpPort());
    factory.setUsername(rabbit.getAdminUsername());
    factory.setPassword(rabbit.getAdminPassword());
    int matching = 0;
    try (Connection connection = factory.newConnection();
        Channel channel = connection.createChannel()) {
      GetResponse message;
      while ((message = channel.basicGet(RabbitMqProducer.QUEUE, true)) != null) {
        Map<String, Object> headers = message.getProps().getHeaders();
        if (messageId.equals(message.getProps().getMessageId())
            && messageId.equals(String.valueOf(headers.get("X-Outbox-Entry-Id")))) {
          matching++;
        }
      }
    }
    return matching;
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** RabbitMQ on a host port chosen before it starts: the port the app was given. */
  private static final class RabbitOnPort extends RabbitMQContainer {

    RabbitOnPort(int hostPort) {
      super("rabbitmq:3-management");
      addFixedExposedPort(hostPort, 5672);
      withStartupTimeout(Duration.ofSeconds(120));
    }
  }
}
