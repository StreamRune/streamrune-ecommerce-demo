package org.streamrune.ecommerce.notifications;

import java.util.List;
import org.streamrune.core.Decider;
import org.streamrune.ecommerce.notifications.NotificationCommand.RecordNotification;
import org.streamrune.ecommerce.notifications.NotificationEvent.NotificationRecorded;

/**
 * The notification aggregate, whose id is the outbox entry id. Deduplication is its decision: the
 * broker delivers an entry at least once, and a delivery of an entry whose stream already holds the
 * notification decides nothing, so nothing is appended. The stream lives in the service's SQLite
 * file, so the decision holds across restarts.
 */
public class NotificationDecider
    implements Decider<NotificationCommand, NotificationState, NotificationEvent> {

  @Override
  public NotificationState initialState() {
    return new NotificationState();
  }

  @Override
  public List<NotificationEvent> decide(NotificationCommand command, NotificationState state) {
    return switch (command) {
      case RecordNotification c when state.recorded() -> List.of();
      case RecordNotification c ->
          List.of(new NotificationRecorded(c.type(), c.body(), c.receivedAt()));
    };
  }

  @Override
  public NotificationState evolve(NotificationState state, NotificationEvent event) {
    return switch (event) {
      case NotificationRecorded e -> new NotificationState(true);
    };
  }
}
