package org.streamrune.ecommerce.commands.saga;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import java.util.Objects;
import org.streamrune.core.saga.LoadedSaga;
import org.streamrune.core.saga.SagaStatus;

/**
 * One fulfillment saga as {@code GET /api/saga/fulfillments/{id}} answers it: the saga's lifecycle
 * {@code status} as the saga store records it, next to the fields of its state.
 *
 * <p>The two statuses say different things. {@code status} is the framework's: where the saga is,
 * {@code COMPENSATED} once a compensation ended it. The state's {@code fulfillmentStatus} is the
 * step the saga reached through the events it applied. A compensation the deadline starts applies
 * no event to the state, so a saga compensated at its deadline reads {@code status: COMPENSATED}
 * with the step it was waiting at, {@code AWAITING_PAYMENT} say; one the customer's cancellation
 * ended reads {@code COMPENSATED} with {@code COMPENSATING}.
 *
 * @param status the saga's lifecycle status
 * @param state the saga's state, whose fields the JSON carries next to {@code status}
 */
public record OrderFulfillmentDetail(
    SagaStatus status, @JsonUnwrapped OrderFulfillmentState state) {

  public OrderFulfillmentDetail {
    Objects.requireNonNull(status, "status is required");
    Objects.requireNonNull(state, "state is required");
  }

  /** The detail of a saga the store loaded. */
  public static OrderFulfillmentDetail of(LoadedSaga<OrderFulfillmentState> loaded) {
    return new OrderFulfillmentDetail(loaded.status(), loaded.state());
  }
}
