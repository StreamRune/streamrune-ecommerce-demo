package org.streamrune.ecommerce.micronaut.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.*;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.ecommerce.micronaut.config.PaymentGatewayCircuitBreaker;
import org.streamrune.ecommerce.micronaut.config.PaymentGatewaySimulator;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import org.streamrune.postgres.PostgresAuditStore;
import org.streamrune.runtime.CircuitBreakerCommandInterceptor;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.OutboxFailedReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer;

@Controller("/api/admin")
public class AdminController {

  /**
   * What the operator does with an entry the runner refused: look at the command's effect, then
   * replay it ({@code ?force=true}) or discard it ({@code DELETE /api/admin/dead-letters/{id}}).
   */
  private static final String REMEDY =
      " Check whether its effect is present: if it is missing, retry with ?force=true; if it is"
          + " present, discard the entry (DELETE /api/admin/dead-letters/{id}).";

  private static final String NOT_DEDUPLICATED_MESSAGE =
      "The command ran without an idempotency key: if its caller already retried it, a replay"
          + " applies it twice."
          + REMEDY;

  private static final String STALE_REPLAY_MESSAGE =
      "The entry is older than the command-inbox retention window, so a replay may not be"
          + " deduplicated."
          + REMEDY;

  /**
   * Why an entry is {@code NOT_ROUTED}: the command bus of this backend names the command and no
   * decider of it handles the command, so a retry here cannot run it.
   */
  private static final String NOT_ROUTED_MESSAGE =
      "No decider of this backend's command bus handles the entry's command: another command bus"
          + " of the application dead-lettered it, and the dead-letter runner on that bus replays"
          + " it. A retry here does not run it, with or without ?force=true.";

  /**
   * Why a replay is {@code NOT_COUNTED}: it ended for a cause outside the command. The framework
   * does not say which one in the outcome; its log line does.
   */
  private static final String NOT_COUNTED_MESSAGE =
      "The replay ended for a cause outside the command, so no attempt was counted and the entry"
          + " stays: the circuit breaker is open, an interceptor refused the command, the key store"
          + " did not answer, the database failed for a moment, or the stored command has a field"
          + " this release does not know. The backend's log names the cause. Retry once it is over.";

  @Inject CircuitBreakerCommandInterceptor circuitBreaker;
  @Inject PaymentGatewayCircuitBreaker paymentGatewayCircuitBreaker;
  @Inject PaymentGatewaySimulator paymentGateway;
  @Inject DeadLetterQueue deadLetterQueue;
  @Inject DeadLetterRetryRunner deadLetterRetryRunner;
  @Inject OutboxStore outboxStore;
  @Inject ObjectMapper objectMapper;
  @Inject SagaDeadLetterStore sagaDeadLetterStore;
  @Inject SagaStore sagaStore;
  @Inject SagaDeadLetterReplayer sagaDeadLetterReplayer;
  @Inject PostgresAuditStore auditStore;

  /**
   * The framework factory is {@code @Requires(property = "streamrune.outbox.enabled", value =
   * "true")}, so the bean is absent while the outbox is disabled (as in the integration tests); see
   * {@link #replayer()}.
   */
  @Inject @Nullable OutboxFailedReplayer outboxFailedReplayer;

  /** Open to every caller: the answer says that the application runs and nothing else. */
  @Get("/health")
  public Map<String, String> health() {
    return Map.of("status", "UP");
  }

  @Get("/circuit-breaker")
  public Map<String, Object> circuitBreakerState() {
    requireAdmin();
    return Map.of(
        "state", circuitBreaker.circuitState(),
        "paymentGateway", paymentGatewayCircuitBreaker.state().name());
  }

  @Get("/dead-letters")
  public List<Map<String, Object>> listDeadLetters(
      @QueryValue(value = "limit", defaultValue = "50") int limit) {
    requireAdmin();
    TypeReference<Map<String, Object>> typeRef = new TypeReference<>() {};
    return deadLetterQueue.read(limit).stream()
        .map(entry -> objectMapper.convertValue(entry, typeRef))
        .toList();
  }

  @Post("/dead-letters/{id}/retry")
  public HttpResponse<Map<String, String>> retryDeadLetter(
      @PathVariable String id, @QueryValue(defaultValue = "false") boolean force) {
    requireAdmin();
    // A replay the inbox cannot deduplicate waits for the operator's ?force=true. A forced replay
    // is audited first: if the audit write fails, nothing is replayed.
    var commandId = new CommandId(id);
    if (force) {
      var entry = deadLetterQueue.find(commandId);
      if (entry.isEmpty()) {
        return HttpResponse.notFound();
      }
      auditOperatorDecision("DLQ_FORCED_REPLAY", entry.get());
    }
    var outcome = deadLetterRetryRunner.retry(commandId, force);
    return retryAnswer(outcome);
  }

  /**
   * The answer to a retry: its outcome, with the reason when the operator has to decide or cannot
   * replay the entry here.
   */
  static HttpResponse<Map<String, String>> retryAnswer(DeadLetterRetryRunner.RetryOutcome outcome) {
    return switch (outcome) {
      case REPLAYED -> HttpResponse.ok(Map.of("outcome", outcome.name()));
      case NOT_FOUND -> HttpResponse.notFound();
      case NOT_DEDUPLICATED ->
          HttpResponse.<Map<String, String>>status(HttpStatus.CONFLICT)
              .body(Map.of("outcome", outcome.name(), "message", NOT_DEDUPLICATED_MESSAGE));
      case STALE_REPLAY_BLOCKED ->
          HttpResponse.<Map<String, String>>status(HttpStatus.CONFLICT)
              .body(Map.of("outcome", outcome.name(), "message", STALE_REPLAY_MESSAGE));
      // Nothing ran and the entry keeps its attempt count, so the operator tries again later: the
      // bus admits no more work (ADMISSION_REFUSED), this replica's code reads the command's
      // aggregate at an older event schema than one it holds, during a rolling deployment
      // (READER_BEHIND), or no command of this replica's release answers to the entry's stored
      // command name: an entry a newer release stored, or a command class renamed without keeping
      // its stored name (UNKNOWN_COMMAND_TYPE).
      case ADMISSION_REFUSED, READER_BEHIND, UNKNOWN_COMMAND_TYPE ->
          HttpResponse.<Map<String, String>>status(HttpStatus.SERVICE_UNAVAILABLE)
              .header("Retry-After", "5")
              .body(Map.of("outcome", outcome.name()));
      // The replay ended for a cause outside the command: an open circuit breaker, an interceptor
      // that refused it, a key store that did not answer, a database that failed for a moment, a
      // stored field this release does not know (NOT_COUNTED). The entry keeps its attempt count
      // and can be replayed once the
      // cause is over, so this is a 503 too, with the reason.
      case NOT_COUNTED ->
          HttpResponse.<Map<String, String>>status(HttpStatus.SERVICE_UNAVAILABLE)
              .header("Retry-After", "5")
              .body(Map.of("outcome", outcome.name(), "message", NOT_COUNTED_MESSAGE));
      // The command bus names the command and routes it to no decider: another bus of the
      // application dead-lettered it, and a retry here never runs it, so the answer is not a 503
      // to retry later, and not a 409, which asks the operator for a forced replay that cannot
      // help either (NOT_ROUTED). Nothing ran and the entry keeps its attempt count.
      case NOT_ROUTED ->
          HttpResponse.<Map<String, String>>status(HttpStatus.UNPROCESSABLE_ENTITY)
              .body(Map.of("outcome", outcome.name(), "message", NOT_ROUTED_MESSAGE));
      case FAILED ->
          HttpResponse.<Map<String, String>>status(HttpStatus.INTERNAL_SERVER_ERROR)
              .body(Map.of("outcome", outcome.name()));
      // The framework may add outcomes in a minor release: one this code does not know is answered
      // as a failure, 500 with its name, so the operator sees that the replay did not succeed.
      default ->
          HttpResponse.<Map<String, String>>status(HttpStatus.INTERNAL_SERVER_ERROR)
              .body(Map.of("outcome", outcome.name()));
    };
  }

  /**
   * Discards a dead-letter entry whose effect is present: the command already ran (its caller
   * retried it), so a replay would apply it a second time. {@code 404} when no entry exists. The
   * decision is audited ({@code DLQ_DISCARDED}) before the entry is removed.
   */
  @Delete("/dead-letters/{id}")
  public HttpResponse<Map<String, String>> discardDeadLetter(@PathVariable String id) {
    requireAdmin();
    var commandId = new CommandId(id);
    var entry = deadLetterQueue.find(commandId);
    if (entry.isEmpty()) {
      return HttpResponse.notFound();
    }
    auditOperatorDecision("DLQ_DISCARDED", entry.get());
    deadLetterQueue.discard(commandId);
    return HttpResponse.ok(Map.of("outcome", "DISCARDED"));
  }

  /**
   * Records an operator's decision about a dead-letter entry in the audit log ({@code audit_log},
   * beside the command's own rows): {@code DLQ_FORCED_REPLAY} or {@code DLQ_DISCARDED}, the entry's
   * command id and stream, and the operator. The row is written before the decision is acted on, so
   * it is the durable record of it: an audit write that fails throws, and nothing is replayed or
   * discarded. The outcome of a forced replay shows elsewhere — a replayed entry is gone and its
   * command has an audit row of its own, a failed one is still listed.
   */
  private void auditOperatorDecision(String decision, DeadLetterQueue.DeadLetterEntry entry) {
    var caller = RequestCaller.current();
    var stream = entry.streamId();
    auditStore.save(
        new AuditEntry(
            entry.commandId(),
            decision,
            stream == null ? null : stream.aggregateType(),
            stream == null ? null : stream.aggregateId(),
            caller.userId(),
            Instant.now(),
            AuditOutcome.SUCCESS,
            null,
            0,
            caller.correlationId()));
  }

  /** Read-only listing: findByStatus never claims; loadPending did — it stalled delivery. */
  @Get("/outbox")
  public List<Map<String, Object>> listOutboxEntries(
      @QueryValue(value = "limit", defaultValue = "50") int limit) {
    requireAdmin();
    return toJson(outboxStore.findByStatus(OutboxStatus.PENDING, limit));
  }

  /**
   * Unresolved FAILED entries, oldest first. On this STRICT channel each one blocks its aggregate.
   */
  @Get("/outbox/failed")
  public List<Map<String, Object>> listFailedOutboxEntries(
      @QueryValue(value = "limit", defaultValue = "50") int limit) {
    requireAdmin();
    return toJson(outboxStore.findByStatus(OutboxStatus.FAILED, limit));
  }

  /**
   * Replays one FAILED entry to PENDING at its original position (delivered before its successors).
   */
  @Post("/outbox/failed/{id}/replay")
  public Map<String, String> replayFailedOutboxEntry(@PathVariable String id) {
    requireAdmin();
    var outcome = replayer().replay(OutboxEntryId.of(id));
    return Map.of("outcome", outcome.name());
  }

  /**
   * {@code @Serdeable}, as every request body in this app: micronaut-serde decodes only types it
   * generated a deserializer for — a bare {@code @Introspected} record fails with a 500.
   */
  @Serdeable
  public record SkipRequest(String reason) {}

  /**
   * Skips one FAILED entry: it will never be delivered; the row records who, when and why, and the
   * aggregate's later entries are claimable on the next poll. {@code skippedBy} is the request
   * identity the framework filter resolved ({@code X-User-Id} in this demo's trusted-gateway mode)
   * — never a header this controller reads itself. An ADMIN always has one: {@code requireAdmin()}
   * refuses a caller without an identity. The {@code @Body} is required, so Micronaut answers 400
   * for a missing or JSON-null body before this method runs.
   */
  @Post("/outbox/failed/{id}/skip")
  public Map<String, String> skipFailedOutboxEntry(
      @PathVariable String id, @Body SkipRequest request) {
    requireAdmin();
    String by = currentUserId();
    if (request.reason() == null || request.reason().isBlank()) {
      throw new HttpStatusException(HttpStatus.BAD_REQUEST, "reason is required");
    }
    var outcome = replayer().skip(OutboxEntryId.of(id), by, request.reason());
    return Map.of("outcome", outcome.name());
  }

  private List<Map<String, Object>> toJson(List<OutboxEntry> entries) {
    TypeReference<Map<String, Object>> typeRef = new TypeReference<>() {};
    return entries.stream().map(entry -> objectMapper.convertValue(entry, typeRef)).toList();
  }

  private OutboxFailedReplayer replayer() {
    if (outboxFailedReplayer == null) {
      throw new HttpStatusException(
          HttpStatus.SERVICE_UNAVAILABLE, "outbox disabled (streamrune.outbox.enabled=false)");
    }
    return outboxFailedReplayer;
  }

  /** The request identity: the ADMIN who is calling, once {@code requireAdmin()} has passed. */
  private static String currentUserId() {
    return OwnerOrAdminAccess.identityOf(RequestCaller.current());
  }

  /**
   * Answers {@code 403} unless the caller is an ADMIN: a caller with an identity whose request
   * carries the ADMIN role ({@code OwnerOrAdminAccess#isAdmin}, the demo's one definition of it).
   * Every route of this controller but {@code /health} asks: the reads show operational state and,
   * in the dead-letter and outbox lists, payloads of other people's commands and events.
   *
   * <p>DEMO SHORTCUT, the gateway stand-in ch. 9 describes: the identity and the role are whatever
   * the client sent in X-User-Id and X-User-Role (the framework filter puts them into the request
   * context). They are checked here so the tutorial does not model an admin surface anyone can
   * call; a real deployment authenticates.
   */
  private static void requireAdmin() {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
  }

  /**
   * Lists quarantined saga dead-letter entries, newest first. The offending event's payload is
   * never included — read {@code event_stream} at {@code eventOffset} to inspect it.
   */
  @Get("/saga-dead-letters")
  public List<Map<String, Object>> listSagaDeadLetters(
      @QueryValue(value = "limit", defaultValue = "50") int limit) {
    requireAdmin();
    return sagaDeadLetterStore.findAll(limit).stream().map(AdminController::sagaEntryJson).toList();
  }

  private static Map<String, Object> sagaEntryJson(SagaDeadLetterStore.SagaDeadLetterEntry entry) {
    var json = new LinkedHashMap<String, Object>();
    json.put("sagaId", entry.sagaId() == null ? null : entry.sagaId().value());
    json.put("sagaType", entry.sagaType().value());
    json.put("eventOffset", entry.eventOffset().value());
    json.put("eventType", entry.eventType().value());
    json.put("errorType", entry.errorType());
    json.put("errorMessage", entry.errorMessage());
    json.put("faultedAt", entry.faultedAt().toString());
    return json;
  }

  /**
   * Lists the ids of order-fulfillment sagas in {@code FAULTED} status, newest first: sagas a
   * poison event faulted ({@code /saga-dead-letters/replay-all} drains their entries) and
   * compensations faulted without an entry ({@code /sagas/faulted/resume} resumes them).
   */
  @Get("/sagas/faulted")
  public List<String> listFaultedSagas(
      @QueryValue(value = "limit", defaultValue = "50") int limit) {
    requireAdmin();
    return sagaStore
        .findByStatus(OrderFulfillmentSaga.SAGA_TYPE, SagaStatus.FAULTED, limit)
        .stream()
        .map(SagaId::value)
        .toList();
  }

  /**
   * Replays one quarantined entry through {@link SagaDeadLetterReplayer#replay}. The replayer never
   * un-faults a saga itself: a {@code FAULTED} row is cleared only by the fed step's own successful
   * write. A single replay is refused ({@code OLDER_ENTRY_PENDING}) while an older entry of the
   * saga is pending; {@code /saga-dead-letters/replay-all} drains a saga. {@code force} lifts only
   * the two key-age refusals ({@code STALE_REDRIVE_BLOCKED}, {@code STALE_COMPENSATION_BLOCKED}),
   * after the operator has checked which commands already executed. Omit {@code sagaId} for an
   * entry whose saga could never be identified.
   */
  @Post("/saga-dead-letters/replay")
  public Map<String, String> replaySagaDeadLetter(
      @QueryValue("sagaId") @Nullable String sagaId,
      @QueryValue("eventOffset") @Nullable Long eventOffset,
      @QueryValue(value = "force", defaultValue = "false") boolean force) {
    GlobalOffset offset = requiredOffset(eventOffset);
    requireAdmin();
    var outcome =
        sagaDeadLetterReplayer.replay(sagaId == null ? null : SagaId.of(sagaId), offset, force);
    return Map.of("outcome", outcome.name());
  }

  /**
   * Drains every quarantined entry of one saga through {@link SagaDeadLetterReplayer#replayAll},
   * oldest event first, stopping at the first entry it cannot feed; one outcome per attempt.
   */
  @Post("/saga-dead-letters/replay-all")
  public Map<String, List<String>> replayAllSagaDeadLetters(
      @QueryValue("sagaId") @Nullable String sagaId,
      @QueryValue(value = "force", defaultValue = "false") boolean force) {
    SagaId saga = requiredSagaId(sagaId);
    requireAdmin();
    var outcomes = sagaDeadLetterReplayer.replayAll(saga, force);
    return Map.of("outcomes", outcomes.stream().map(Enum::name).toList());
  }

  /**
   * Resumes a compensation faulted without a dead-letter entry — the compensation retry sweeper
   * gave up on it — through {@link SagaDeadLetterReplayer#resumeFaulted}. {@code force} lifts only
   * {@code STALE_COMPENSATION_BLOCKED}.
   */
  @Post("/sagas/faulted/resume")
  public Map<String, String> resumeFaultedSaga(
      @QueryValue("sagaId") @Nullable String sagaId,
      @QueryValue(value = "force", defaultValue = "false") boolean force) {
    SagaId saga = requiredSagaId(sagaId);
    requireAdmin();
    var outcome = sagaDeadLetterReplayer.resumeFaulted(saga, force);
    return Map.of("outcome", outcome.name());
  }

  /**
   * Discards a quarantined entry without replaying it, through {@link
   * SagaDeadLetterReplayer#discard}, which also releases the saga's dead-letter shield once the
   * saga has no entry left. Omit {@code sagaId} for an entry whose saga could never be identified.
   */
  @Delete("/saga-dead-letters")
  public Map<String, Boolean> discardSagaDeadLetter(
      @QueryValue("sagaId") @Nullable String sagaId,
      @QueryValue("eventOffset") @Nullable Long eventOffset) {
    GlobalOffset offset = requiredOffset(eventOffset);
    requireAdmin();
    boolean discarded =
        sagaDeadLetterReplayer.discard(sagaId == null ? null : SagaId.of(sagaId), offset);
    return Map.of("discarded", discarded);
  }

  private static SagaId requiredSagaId(String sagaId) {
    if (sagaId == null) {
      throw new HttpStatusException(HttpStatus.BAD_REQUEST, "sagaId is required");
    }
    return SagaId.of(sagaId);
  }

  private static GlobalOffset requiredOffset(Long eventOffset) {
    if (eventOffset == null) {
      throw new HttpStatusException(HttpStatus.BAD_REQUEST, "eventOffset is required");
    }
    return GlobalOffset.of(eventOffset);
  }

  @Post("/payment-failure/toggle")
  public Map<String, Boolean> togglePaymentFailure() {
    requireAdmin();
    boolean current = paymentGateway.isFailureInjected();
    paymentGateway.setFailureInjected(!current);
    return Map.of("failureInjected", !current);
  }

  @Get("/payment-failure")
  public Map<String, Boolean> paymentFailureState() {
    requireAdmin();
    return Map.of("failureInjected", paymentGateway.isFailureInjected());
  }

  /**
   * Switches the payment gateway's outage on or off. While it is on the gateway answers no call: a
   * new payment stays {@code PENDING} and its event is delivered again, the gateway breaker opens
   * after three calls without an answer, and the payments go through once it is off again.
   */
  @Post("/payment-outage/toggle")
  public Map<String, Boolean> togglePaymentOutage() {
    requireAdmin();
    boolean current = paymentGateway.isOutage();
    paymentGateway.setOutage(!current);
    return Map.of("outage", !current);
  }

  @Get("/payment-outage")
  public Map<String, Boolean> paymentOutageState() {
    requireAdmin();
    return Map.of("outage", paymentGateway.isOutage());
  }
}
