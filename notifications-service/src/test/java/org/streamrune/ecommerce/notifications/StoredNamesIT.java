package org.streamrune.ecommerce.notifications;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.StoredNamesAssertion;

/**
 * Pins every name the service stores data under: the command name of the command bus the framework
 * builds in the running service (the command inbox holds it) and the event and state names of the
 * event type registry ({@code event_stream} and {@code snapshot_store}). Rows already in the SQLite
 * file carry these names, so a rename that changed one would leave them unread; the test fails
 * first and names the line that keeps the stored name. The names are committed in {@code
 * src/test/resources/stored-names.txt}.
 */
@QuarkusTest
@QuarkusTestResource(NotificationsTestResources.class)
class StoredNamesIT {

  private static final Path NAMES = Path.of("src/test/resources/stored-names.txt");

  @Inject VirtualThreadCommandBus commandBus;
  @Inject EventTypeRegistry eventTypes;

  @Test
  void every_stored_name_is_kept() {
    StoredNamesAssertion.of(NAMES)
        .commands(commandBus.commandTypes())
        .events(eventTypes)
        .assertMatches();
  }
}
