package org.streamrune.ecommerce.notifications;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code GET /received} shows the newest 200 rows, newest first, out of a table that keeps every
 * row. The rows are read through the SQLite read-model store, which sorts {@code receivedAt} by its
 * JSON text: half of the times below fall on a whole second, whose default ISO text ({@code
 * ...:05Z}) would sort after the half second before it ({@code ...:04.5Z}).
 */
class NewestReceivedTest {

  @TempDir Path directory;

  @Test
  void theNewestTwoHundredAreShownNewestFirst() {
    Instant start = Instant.parse("2026-12-13T10:00:00Z");
    try (HandWiredService service = new HandWiredService(directory.resolve("notifications.db"))) {
      for (int i = 0; i <= ReceivedNotificationsProjection.NEWEST; i++) {
        String entryId = "entry-" + i;
        service
            .readModels
            .repository()
            .save(
                HandWiredService.ROWS,
                entryId,
                new ReceivedNotification(
                    "OrderConfirmed", "{}", entryId, start.plusMillis(500L * i)));
      }

      List<ReceivedNotification> newest = service.projection.newest();

      assertThat(service.rows()).hasSize(201);
      assertThat(newest).hasSize(200);
      assertThat(newest.getFirst().entryId()).isEqualTo("entry-200");
      assertThat(newest.getLast().entryId()).isEqualTo("entry-1");
      assertThat(newest)
          .extracting(ReceivedNotification::receivedAt)
          .isSortedAccordingTo((a, b) -> b.compareTo(a));
    }
  }
}
