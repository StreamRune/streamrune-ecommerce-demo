package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.CommandBus.CommandResult;
import org.streamrune.ecommerce.notifications.NotificationCommand.RecordNotification;

/**
 * The notifications and their deduplication outlive the process: everything is in the SQLite file.
 * The service's own pool, event names, decider and projection run twice on one file, as the service
 * does across a restart ({@link HandWiredService}); the first run is closed completely, the
 * instance guard released, before the second opens a fresh {@code SqliteDatabase} on the file.
 */
class DurableAcrossRestartTest {

  @TempDir Path directory;

  @Test
  void rowsAndDeduplicationSurviveARestart() {
    Path file = directory.resolve("notifications.db");
    RecordNotification projected = record("entry-restart");
    RecordNotification notYetProjected = record("entry-unprojected");

    try (HandWiredService first = new HandWiredService(file)) {
      first.projections.start();
      assertThat(first.commandBus.execute(projected).events()).hasSize(1);
      await().atMost(10, SECONDS).until(() -> first.row("entry-restart").isPresent());
      // The process dies after the ack and before the projection has the row: the event is in
      // the file, the row is not.
      first.projections.close();
      assertThat(first.commandBus.execute(notYetProjected).events()).hasSize(1);
      assertThat(first.row("entry-unprojected")).isEmpty();
    }

    try (HandWiredService second = new HandWiredService(file)) {
      assertThat(second.row("entry-restart"))
          .as("the row, read before the second run's projection has run")
          .contains(
              new ReceivedNotification(
                  "OrderConfirmed",
                  "{\"orderId\":\"o-entry-restart\"}",
                  "entry-restart",
                  projected.receivedAt()));

      CommandResult again = second.commandBus.execute(projected);
      assertThat(again.events()).as("the decider found the stream in the file").isEmpty();
      assertThat(second.events("entry-restart")).isEqualTo(1);

      second.projections.start();
      await()
          .atMost(10, SECONDS)
          .alias("the projection resumes from its checkpoint and writes the missing row")
          .until(() -> second.row("entry-unprojected").isPresent());
      assertThat(second.rows()).hasSize(2);
    }
  }

  private static RecordNotification record(String entryId) {
    return new RecordNotification(
        entryId,
        "OrderConfirmed",
        "{\"orderId\":\"o-" + entryId + "\"}",
        Instant.now().truncatedTo(ChronoUnit.MICROS));
  }
}
