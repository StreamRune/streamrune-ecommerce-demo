package org.streamrune.ecommerce.spring.controller;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;

/**
 * The answer of {@code POST /api/admin/dead-letters/{id}/retry} to the outcome of a replay that the
 * running application cannot produce: {@code NOT_ROUTED}, an entry whose command the command bus
 * names and routes to no decider, which only an application with a second command bus over the same
 * dead-letter queue stores. A retry here never runs it, so the answer is {@code 422} with the
 * reason, neither a {@code 503} to retry later nor a {@code 409} that asks for a forced replay. The
 * outcomes the application does produce are covered against the running application ({@code
 * DeadLetterReplayPolicyIT}).
 */
class AdminControllerRetryAnswerTest {

  @Test
  void anEntryNoDeciderOfTheBusHandles_is422_withTheReason_andNoRetryAfter() {
    var answer = AdminController.retryAnswer(RetryOutcome.NOT_ROUTED);

    assertThat(answer.getStatusCode().value()).isEqualTo(422);
    assertThat(answer.getHeaders().getFirst("Retry-After")).isNull();
    assertThat(answer.getBody())
        .containsEntry("outcome", "NOT_ROUTED")
        .hasEntrySatisfying(
            "message", message -> assertThat(message).contains("another command bus"));
  }
}
