package org.streamrune.ecommerce.notifications;

import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.PageRequest;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.ecommerce.notifications.NotificationEvent.NotificationRecorded;

/**
 * The received notifications as {@code GET /received} shows them: one row per outbox entry id in
 * the {@code received_notification} read model of the service's SQLite file.
 *
 * <p>{@code TRANSACTIONAL_LOCAL}: the row and the projection's checkpoint commit in one
 * transaction, so a crash between the two leaves neither, and the projection applies the event
 * again from the checkpoint it had. The rows are kept: the service does not trim them, and the
 * endpoint shows the newest {@value #NEWEST}.
 */
@ProjectionConfig(
    name = ReceivedNotificationsProjection.NAME,
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class ReceivedNotificationsProjection extends BaseProjection {

  static final String NAME = "received_notification";

  /** How many rows {@code GET /received} shows, the newest first. */
  static final int NEWEST = 200;

  public ReceivedNotificationsProjection(ProjectionRepository repository) {
    super(repository, NAME);
  }

  @Override
  public void process(List<EventEnvelope> events) {
    for (EventEnvelope envelope : events) {
      if (envelope.event() instanceof NotificationRecorded e) {
        String entryId = envelope.aggregateId().value();
        save(entryId, new ReceivedNotification(e.type(), e.body(), entryId, e.receivedAt()));
      }
    }
  }

  /** The newest rows, by the time the service received them. */
  public List<ReceivedNotification> newest() {
    return repository
        .findAll(
            projectionName(),
            ReceivedNotification.class,
            PageRequest.of(0, NEWEST, Sort.by("receivedAt", SortDirection.DESC)))
        .content();
  }
}
