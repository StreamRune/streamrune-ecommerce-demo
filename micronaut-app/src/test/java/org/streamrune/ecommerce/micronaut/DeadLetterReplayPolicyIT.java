package org.streamrune.ecommerce.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.MediaType;
import io.micronaut.http.MutableHttpRequest;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterQueue.DeadLetterPublishRequest;
import org.streamrune.core.EventStore;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.UserId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.domain.inventory.InventoryEvent;
import org.streamrune.ecommerce.domain.inventory.InventoryState;
import org.streamrune.runtime.DeadLetterRetryRunner;

/**
 * Which dead-lettered commands the retry runner replays on its own, and what the operator's Retry
 * does with the rest, as in the Spring and Quarkus apps. A keyed entry is replayed on the schedule,
 * and the command inbox answers it with the recorded result when the caller already retried with
 * the same key. An unkeyed entry waits for an operator; the plain Retry answers {@code 409}, and
 * the operator then replays it ({@code ?force=true}) or discards it ({@code DELETE}). Either
 * decision is written into the audit log ({@code DLQ_FORCED_REPLAY}, {@code DLQ_DISCARDED}) before
 * it is acted on, and an audit row that cannot be written stops it.
 *
 * <p>The runner reports the two dead-letter meters to the app's Micrometer registry, which the test
 * reads, as the Spring and Quarkus tests do. The tests run with {@code
 * app.dead-letter.poll-interval=1s}, and move an entry's {@code published_at} past the policy's
 * initial delay (60 s with jitter) where they wait for the schedule.
 */
@MicronautTest(transactional = false)
class DeadLetterReplayPolicyIT extends AbstractIntegrationTest {

  private static final Duration SCHEDULE = Duration.ofSeconds(20);

  @Inject
  @Client("/")
  HttpClient client;

  @Inject DataSource dataSource;
  @Inject DeadLetterQueue deadLetterQueue;
  @Inject EventStore eventStore;
  @Inject MeterRegistry meterRegistry;
  @Inject DeadLetterRetryRunner deadLetterRetryRunner;

  @Test
  void aKeyedAdjustmentThatFailed_isReplayedOnTheSchedule() throws Exception {
    String pid = createProduct();
    CommandId commandId = failedAdjustment(pid, UUID.randomUUID().toString());

    becomeDue(commandId);

    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(deadLetterQueue.find(commandId)).isEmpty());
    assertThat(inventoryAdjustments(pid)).as("the scheduled replay applied the adjustment").isOne();
  }

  @Test
  void aKeyedAdjustmentTheCallerRetried_isNotAppliedAgainByTheSchedule() throws Exception {
    String pid = createProduct();
    String key = UUID.randomUUID().toString();
    CommandId commandId = failedAdjustment(pid, key);

    // The caller saw the 500 and sent the request again, with the same key: it succeeds.
    assertThat(send(adjustInventory(pid, key)).status()).isEqualTo(200);
    assertThat(inventoryAdjustments(pid)).isOne();

    becomeDue(commandId);

    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(deadLetterQueue.find(commandId)).isEmpty());
    assertThat(inventoryAdjustments(pid))
        .as("the inbox answered the replay with the result of the caller's retry")
        .isOne();
  }

  @Test
  void anUnkeyedAdjustmentTheCallerRetried_waitsForAnOperator_andIsCounted() throws Exception {
    String pid = createProduct();
    CommandId commandId = failedAdjustment(pid, null);
    assertThat(send(adjustInventory(pid, null)).status()).isEqualTo(200);
    assertThat(inventoryAdjustments(pid)).isOne();

    becomeDue(commandId);
    // A keyed entry made due after it: once the schedule has replayed this one, a poll has run
    // while the unkeyed entry was due.
    CommandId witness = failedAdjustment(createProduct(), UUID.randomUUID().toString());
    becomeDue(witness);
    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(deadLetterQueue.find(witness)).isEmpty());

    var entry = deadLetterQueue.find(commandId);
    assertThat(entry).as("the schedule leaves an unkeyed entry alone").isPresent();
    assertThat(entry.get().dlqAttempts()).isZero();
    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(awaitingOperatorGauge()).isEqualTo(awaitingOperator()));
    assertThat(awaitingOperatorGauge())
        .as("the runner samples the entries it leaves to an operator")
        .isGreaterThanOrEqualTo(1.0);

    var refused = send(retry(commandId, false, "ops-1"));
    assertThat(refused.status()).isEqualTo(409);
    assertThat(refused.body()).contains("NOT_DEDUPLICATED").contains("?force=true");
    assertThat(inventoryAdjustments(pid)).as("a plain Retry never runs it a second time").isOne();
    assertThat(decisions(commandId, "DLQ_FORCED_REPLAY")).isEmpty();
  }

  @Test
  void aForcedRetryReplaysTheEntry_andTheAuditLogNamesTheOperator() throws Exception {
    String pid = createProduct();
    CommandId commandId = failedAdjustment(pid, null);

    var replayed = send(retry(commandId, true, "ops-7"));
    assertThat(replayed.status()).isEqualTo(200);
    assertThat(replayed.body()).contains("REPLAYED");

    assertThat(inventoryAdjustments(pid)).isOne();
    assertThat(deadLetterQueue.find(commandId)).isEmpty();
    assertThat(decisions(commandId, "DLQ_FORCED_REPLAY"))
        .containsExactly("ops-7 SUCCESS inventory:" + pid);
  }

  @Test
  void aForcedRetryWhoseAuditRowCannotBeWritten_replaysNothing() throws Exception {
    String pid = createProduct();
    CommandId commandId = failedAdjustment(pid, null);

    try (var refused = new AuditFailureInjection(dataSource, commandId)) {
      assertThat(send(retry(commandId, true, "ops-7")).status()).isGreaterThanOrEqualTo(500);
    }

    assertThat(inventoryAdjustments(pid)).as("an unrecorded decision is not acted on").isZero();
    assertThat(deadLetterQueue.find(commandId)).isPresent();
    assertThat(decisions(commandId, "DLQ_FORCED_REPLAY")).isEmpty();
  }

  @Test
  void aDiscardRemovesTheEntry_namesTheOperator_andTheAwaitingGaugeDrops() throws Exception {
    String pid = createProduct();
    CommandId commandId = failedAdjustment(pid, null);
    // The caller's retry succeeded: the effect is present, so the operator discards the entry.
    assertThat(send(adjustInventory(pid, null)).status()).isEqualTo(200);
    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(awaitingOperatorGauge()).isEqualTo(awaitingOperator()));
    double before = awaitingOperatorGauge();

    var discarded = send(discard(commandId, "ops-7"));
    assertThat(discarded.status()).isEqualTo(200);
    assertThat(discarded.body()).contains("DISCARDED");

    assertThat(deadLetterQueue.find(commandId)).isEmpty();
    assertThat(inventoryAdjustments(pid)).as("a discard runs nothing").isOne();
    assertThat(decisions(commandId, "DLQ_DISCARDED"))
        .containsExactly("ops-7 SUCCESS inventory:" + pid);
    await()
        .atMost(SCHEDULE)
        .untilAsserted(() -> assertThat(awaitingOperatorGauge()).isEqualTo(before - 1));
  }

  @Test
  void aDiscardWhoseAuditRowCannotBeWritten_keepsTheEntry() throws Exception {
    CommandId commandId = failedAdjustment(createProduct(), null);

    try (var refused = new AuditFailureInjection(dataSource, commandId)) {
      assertThat(send(discard(commandId, "ops-7")).status()).isGreaterThanOrEqualTo(500);
    }

    assertThat(deadLetterQueue.find(commandId)).isPresent();
    assertThat(decisions(commandId, "DLQ_DISCARDED")).isEmpty();
  }

  @Test
  void aDiscardOfAnUnknownEntryIs404_andAuditsNothing() throws Exception {
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());

    assertThat(send(discard(commandId, "ops-7")).status()).isEqualTo(404);

    assertThat(decisions(commandId, "DLQ_DISCARDED")).isEmpty();
  }

  @Test
  void aKeyedEntryOlderThanTheInboxWindow_isRefused_counted_andReplayedOnlyWhenForced() {
    String pid = createProduct();
    double refusedBefore = staleRefusals();
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());
    deadLetterQueue.publish(
        new DeadLetterPublishRequest(
            "{\"productId\":\"" + pid + "\",\"quantityChange\":5,\"reason\":\"restock\"}",
            "AdjustInventory",
            commandId,
            StreamId.of(InventoryState.TYPE, AggregateId.of(pid)),
            IllegalStateException.class.getName(),
            "transient downstream failure",
            3,
            // First received eight days ago: the inbox (7 days) may have pruned the key.
            Instant.now().minus(Duration.ofDays(8)),
            CorrelationId.of("corr-" + UUID.randomUUID()),
            UserId.of("admin-1"),
            null,
            IdempotencyKey.scopedTo("admin-1", UUID.randomUUID().toString())));

    var refused = send(retry(commandId, false, "ops-1"));
    assertThat(refused.status()).isEqualTo(409);
    assertThat(refused.body()).contains("STALE_REPLAY_BLOCKED");
    assertThat(staleRefusals() - refusedBefore).isEqualTo(1.0);
    assertThat(inventoryAdjustments(pid)).isZero();

    assertThat(send(retry(commandId, true, "ops-1")).status()).isEqualTo(200);
    assertThat(inventoryAdjustments(pid)).isOne();
  }

  /**
   * A replay on a replica whose code reads the inventory's stream at an older event schema than one
   * it holds — a replica still on the previous release during a rolling deployment — fails before
   * anything is appended ({@code READER_BEHIND}): the endpoint answers {@code 503} with {@code
   * Retry-After}, the entry keeps its attempt count, and the replay succeeds once the stream is
   * readable. The test raises the stored {@code schema_version} of the inventory's events above
   * every version the app's upcasters reach, then puts it back.
   */
  @Test
  void aReplayOnAReplicaBehindTheStoredSchema_is503_andLeavesTheEntryAsItWas() throws Exception {
    String pid = createProduct();
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());
    deadLetterQueue.publish(
        new DeadLetterPublishRequest(
            "{\"productId\":\"" + pid + "\",\"quantityChange\":5,\"reason\":\"restock\"}",
            "AdjustInventory",
            commandId,
            StreamId.of(InventoryState.TYPE, AggregateId.of(pid)),
            IllegalStateException.class.getName(),
            "transient downstream failure",
            3,
            Instant.now(),
            CorrelationId.of("corr-" + UUID.randomUUID()),
            UserId.of("admin-1"),
            null,
            IdempotencyKey.scopedTo("admin-1", UUID.randomUUID().toString())));
    Answer refused;
    try (var ahead = new StoredSchemaAhead(dataSource, pid)) {
      refused = send(retry(commandId, false, "ops-1"));
    }
    assertThat(refused.status()).as(refused.body()).isEqualTo(503);
    assertThat(refused.retryAfter()).isEqualTo("5");
    assertThat(refused.body()).contains("READER_BEHIND");

    var entry = deadLetterQueue.find(commandId);
    assertThat(entry).as("the entry stays for a replica that reads the stream").isPresent();
    assertThat(entry.get().dlqAttempts()).as("the refusal is not counted").isZero();
    assertThat(inventoryAdjustments(pid)).isZero();

    var replayed = send(retry(commandId, false, "ops-1"));
    assertThat(replayed.status()).as(replayed.body()).isEqualTo(200);
    assertThat(replayed.body()).contains("REPLAYED");
    assertThat(inventoryAdjustments(pid)).isOne();
  }

  /**
   * An entry stored under a command name no command of this release answers to — one a newer
   * release stored, or one of a command class renamed without keeping its stored name — is not
   * replayed ({@code UNKNOWN_COMMAND_TYPE}): the endpoint answers {@code 503} with {@code
   * Retry-After}, nothing runs, and the entry keeps its attempt count, so it waits for a release
   * that answers to the name. Forcing the replay changes nothing.
   */
  @Test
  void aReplayOfAnEntryUnderACommandNameNoCommandAnswersTo_is503_andCountsNoAttempt()
      throws Exception {
    String pid = createProduct();
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());
    deadLetterQueue.publish(
        new DeadLetterPublishRequest(
            "{\"productId\":\"" + pid + "\",\"quantityChange\":5,\"reason\":\"restock\"}",
            "RestockInventory",
            commandId,
            StreamId.of(InventoryState.TYPE, AggregateId.of(pid)),
            IllegalStateException.class.getName(),
            "transient downstream failure",
            3,
            Instant.now(),
            CorrelationId.of("corr-" + UUID.randomUUID()),
            UserId.of("admin-1"),
            null,
            IdempotencyKey.scopedTo("admin-1", UUID.randomUUID().toString())));
    for (boolean force : new boolean[] {false, true}) {
      Answer refused = send(retry(commandId, force, "ops-1"));
      assertThat(refused.status()).as(refused.body()).isEqualTo(503);
      assertThat(refused.retryAfter()).isEqualTo("5");
      assertThat(refused.body()).contains("UNKNOWN_COMMAND_TYPE");
    }

    var entry = deadLetterQueue.find(commandId);
    assertThat(entry).as("the entry stays for a release that answers to its name").isPresent();
    assertThat(entry.get().dlqAttempts()).as("the refusal is not counted").isZero();
    assertThat(inventoryAdjustments(pid)).isZero();
  }

  /**
   * A stored command with a field this release does not know — a newer release stored it — ends the
   * replay for a cause outside the command ({@code NOT_COUNTED}): the endpoint answers {@code 503}
   * with {@code Retry-After} and says that no attempt was counted and why that happens, and the
   * entry keeps its attempt count. An open circuit breaker, a refusing interceptor and a key store
   * that does not answer have the same answer.
   */
  @Test
  void aReplayOfACommandWithAFieldThisReleaseDoesNotKnow_is503_andCountsNoAttempt()
      throws Exception {
    String pid = createProduct();
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());
    deadLetterQueue.publish(
        new DeadLetterPublishRequest(
            "{\"productId\":\""
                + pid
                + "\",\"quantityChange\":5,\"reason\":\"restock\",\"warehouse\":\"north\"}",
            "AdjustInventory",
            commandId,
            StreamId.of(InventoryState.TYPE, AggregateId.of(pid)),
            IllegalStateException.class.getName(),
            "transient downstream failure",
            3,
            Instant.now(),
            CorrelationId.of("corr-" + UUID.randomUUID()),
            UserId.of("admin-1"),
            null,
            IdempotencyKey.scopedTo("admin-1", UUID.randomUUID().toString())));
    for (boolean force : new boolean[] {false, true}) {
      Answer refused = send(retry(commandId, force, "ops-1"));
      assertThat(refused.status()).as(refused.body()).isEqualTo(503);
      assertThat(refused.retryAfter()).isEqualTo("5");
      assertThat(refused.body()).contains("NOT_COUNTED").contains("no attempt was counted");
    }

    var entry = deadLetterQueue.find(commandId);
    assertThat(entry).as("the entry stays for a release that knows the field").isPresent();
    assertThat(entry.get().dlqAttempts()).as("the replay is not counted").isZero();
    assertThat(inventoryAdjustments(pid)).isZero();
  }

  /**
   * The dead-letter queue's table cannot be read, as during an outage of the database, in which the
   * queue lives too: the endpoint answers {@code 500} with the same generic body in the three apps.
   * The event store's own message goes to the log and not to the client.
   */
  @Test
  void aQueueThatCannotBeRead_is500_andTheAnswerDoesNotQuoteTheException() throws Exception {
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());
    String path = "/api/admin/dead-letters/" + commandId.value() + "/retry";
    renameTable("dead_letter_queue", "dead_letter_queue_away");
    try {
      Answer failed = send(retry(commandId, false, "ops-1"));
      assertThat(failed.status()).as(failed.body()).isEqualTo(500);
      assertThat(failed.body())
          .contains("\"status\":500", "\"error\":\"Internal Server Error\"", "\"timestamp\":")
          .contains("\"path\":\"" + path + "\"")
          .doesNotContain("message", "dead letter");
    } finally {
      renameTable("dead_letter_queue_away", "dead_letter_queue");
    }
  }

  private void renameTable(String from, String to) throws Exception {
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement("ALTER TABLE " + from + " RENAME TO " + to)) {
      ps.execute();
      if (!conn.getAutoCommit()) {
        conn.commit();
      }
    }
  }

  @Test
  void aForcedRetryOfAnUnknownEntryIs404_andAuditsNothing() throws Exception {
    CommandId commandId = CommandId.of(UUID.randomUUID().toString());

    assertThat(send(retry(commandId, true, "ops-1")).status()).isEqualTo(404);

    assertThat(decisions(commandId, "DLQ_FORCED_REPLAY")).isEmpty();
  }

  /** {@code POST /adjust} while the store refuses the event: the bus dead-letters the command. */
  private CommandId failedAdjustment(String pid, String key) throws Exception {
    Answer answer;
    try (var failures = new AppendFailureInjection(dataSource)) {
      failures.failAppend(InventoryState.TYPE, pid, "InventoryAdjusted");
      answer = send(adjustInventory(pid, key));
    }
    assertThat(answer.status()).as(answer.body()).isEqualTo(key == null ? 500 : 503);
    assertThat(answer.retryAfter()).isEqualTo(key == null ? null : "60");
    assertThat(answer.body())
        .contains(
            "\"reason\":\"" + (key == null ? "AWAITING_OPERATOR" : "QUEUED_FOR_REPLAY") + "\"");
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT command_id, idempotency_key FROM dead_letter_queue WHERE aggregate_id = ?")) {
      ps.setString(1, pid);
      try (ResultSet rs = ps.executeQuery()) {
        assertThat(rs.next()).as("the failed adjustment is dead-lettered").isTrue();
        CommandId commandId = CommandId.of(rs.getString(1));
        assertThat(answer.body())
            .as("the answer names the entry")
            .contains("\"commandId\":\"" + commandId.value() + "\"");
        if (key == null) {
          assertThat(rs.getString(2)).isNull();
        } else {
          assertThat(rs.getString(2)).as("the entry keeps the caller's key").endsWith(key);
        }
        return commandId;
      }
    }
  }

  /**
   * Raises the stored {@code schema_version} of every event of one product's inventory above what
   * the app's upcasters reach, as a newer release would have stored them; {@link #close()} puts it
   * back.
   */
  private static final class StoredSchemaAhead implements AutoCloseable {

    private static final int AHEAD = 1000;

    private final DataSource dataSource;
    private final String productId;

    StoredSchemaAhead(DataSource dataSource, String productId) throws Exception {
      this.dataSource = dataSource;
      this.productId = productId;
      shift(AHEAD);
    }

    @Override
    public void close() throws Exception {
      shift(-AHEAD);
    }

    private void shift(int by) throws Exception {
      try (Connection conn = dataSource.getConnection();
          PreparedStatement ps =
              conn.prepareStatement(
                  "UPDATE event_stream SET schema_version = schema_version + ?"
                      + " WHERE aggregate_type = 'inventory' AND aggregate_id = ?")) {
        ps.setInt(1, by);
        ps.setString(2, productId);
        assertThat(ps.executeUpdate()).isPositive();
        if (!conn.getAutoCommit()) {
          conn.commit();
        }
      }
    }
  }

  /** Moves the entry past the policy's initial delay, so the next poll finds it due. */
  private void becomeDue(CommandId commandId) throws Exception {
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "UPDATE dead_letter_queue SET published_at = now() - interval '10 minutes'"
                    + " WHERE command_id = ?")) {
      ps.setString(1, commandId.value());
      assertThat(ps.executeUpdate()).isOne();
      if (!conn.getAutoCommit()) {
        conn.commit();
      }
    }
  }

  /** The audit rows of an operator's decision about the entry: "user outcome type:id". */
  private List<String> decisions(CommandId commandId, String decision) throws Exception {
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT user_id, outcome, aggregate_type, aggregate_id FROM audit_log"
                    + " WHERE command_id = ? AND command_type = ?")) {
      ps.setString(1, commandId.value());
      ps.setString(2, decision);
      try (ResultSet rs = ps.executeQuery()) {
        List<String> rows = new ArrayList<>();
        while (rs.next()) {
          rows.add(
              rs.getString(1)
                  + " "
                  + rs.getString(2)
                  + " "
                  + rs.getString(3)
                  + ":"
                  + rs.getString(4));
        }
        return rows;
      }
    }
  }

  private double awaitingOperatorGauge() {
    return meterRegistry.get(MetricNames.DLQ_AWAITING_OPERATOR).gauge().value();
  }

  /** What the gauge counts, read from the queue the way the runner samples it. */
  private double awaitingOperator() {
    return deadLetterQueue.countAwaitingOperator(
        deadLetterRetryRunner.policy().maxRetries(),
        true,
        Instant.now().minus(deadLetterRetryRunner.inboxRetentionMaxAge()));
  }

  private double staleRefusals() {
    return meterRegistry.find(MetricNames.DLQ_STALE_REPLAY_BLOCKED).counters().stream()
        .mapToDouble(Counter::count)
        .sum();
  }

  private String createProduct() {
    String pid = "m-dlq-policy-" + System.nanoTime();
    var created =
        send(
            HttpRequest.POST(
                    "/api/products",
                    """
                    {"productId": "%s", "name": "Replayed", "description": "dead-letter policy",
                     "category": "Test", "price": 5.00}"""
                        .formatted(pid))
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-User-Role", "ADMIN")
                .header("X-User-Id", "admin-1"));
    assertThat(created.status()).isEqualTo(200);
    var received =
        send(
            HttpRequest.POST("/api/inventory/" + pid + "/receive", "{\"quantity\": 3}")
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-User-Role", "ADMIN")
                .header("X-User-Id", "admin-1"));
    assertThat(received.status()).isEqualTo(200);
    return pid;
  }

  private static MutableHttpRequest<String> adjustInventory(String pid, String key) {
    var request =
        HttpRequest.POST(
                "/api/inventory/" + pid + "/adjust",
                "{\"quantityChange\": 5, \"reason\": \"restock\"}")
            .contentType(MediaType.APPLICATION_JSON)
            .header("X-User-Role", "ADMIN")
            .header("X-User-Id", "admin-1");
    return key == null ? request : request.header("Idempotency-Key", key);
  }

  private static MutableHttpRequest<?> discard(CommandId commandId, String operator) {
    return HttpRequest.DELETE("/api/admin/dead-letters/" + commandId.value())
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", operator);
  }

  private static MutableHttpRequest<String> retry(
      CommandId commandId, boolean force, String operator) {
    return HttpRequest.POST(
            "/api/admin/dead-letters/"
                + commandId.value()
                + "/retry"
                + (force ? "?force=true" : ""),
            "")
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", operator);
  }

  /** An answer's status, body and {@code Retry-After} header ({@code null} without one). */
  private record Answer(int status, String body, String retryAfter) {}

  private Answer send(MutableHttpRequest<?> request) {
    try {
      var response = client.toBlocking().exchange(request, String.class);
      return new Answer(
          response.getStatus().getCode(),
          response.getBody().orElse(""),
          response.getHeaders().get("Retry-After"));
    } catch (HttpClientResponseException e) {
      return new Answer(
          e.getStatus().getCode(),
          e.getResponse().getBody(String.class).orElse(""),
          e.getResponse().getHeaders().get("Retry-After"));
    }
  }

  private long inventoryAdjustments(String pid) {
    return eventStore
        .readStream(
            StreamId.of(InventoryState.TYPE, AggregateId.of(pid)),
            Version.initial(),
            Integer.MAX_VALUE)
        .stream()
        .filter(e -> e.event() instanceof InventoryEvent.InventoryAdjusted)
        .count();
  }
}
