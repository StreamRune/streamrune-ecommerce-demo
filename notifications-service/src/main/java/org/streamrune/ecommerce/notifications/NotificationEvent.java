package org.streamrune.ecommerce.notifications;

import java.time.Instant;
import org.streamrune.core.DomainEvent;

/**
 * What happened to a notification. The stream is {@code notification:<entry id>}, so the event does
 * not repeat the id.
 */
public sealed interface NotificationEvent extends DomainEvent {

  /** An integration event was received and recorded, once per outbox entry id. */
  record NotificationRecorded(String type, String body, Instant receivedAt)
      implements NotificationEvent {}
}
