package org.streamrune.ecommerce.notifications;

import java.time.Instant;
import org.streamrune.core.Command;

/** What the consumer asks of a notification. */
public sealed interface NotificationCommand extends Command {

  /**
   * Records one integration event the service received: the outbox entry id the e-shop gave it, the
   * event's type and body, and when the service received it.
   */
  record RecordNotification(String entryId, String type, String body, Instant receivedAt)
      implements NotificationCommand {}
}
