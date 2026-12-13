package org.streamrune.ecommerce.notifications;

import org.streamrune.core.AggregateState;
import org.streamrune.core.types.AggregateType;

/** What the decider needs to know of a notification: whether it is recorded already. */
public record NotificationState(boolean recorded) implements AggregateState {

  /**
   * The aggregate type the decider is registered under: one stream per outbox entry id, {@code
   * notification:<entry id>}.
   */
  public static final AggregateType TYPE = AggregateType.of("notification");

  public NotificationState() {
    this(false);
  }
}
