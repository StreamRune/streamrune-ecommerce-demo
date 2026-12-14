package org.streamrune.ecommerce.quarkus;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.StoredNamesAssertion;

/**
 * Pins the command names the application stores data under — the command inbox, the dead-letter
 * queue and the audit log hold them — against {@code src/test/resources/stored-names.txt}. The
 * names are read from the command bus the framework builds in the running application, so a {@code
 * CommandNames} bean that pins the name of a renamed command is what the test sees: a rename
 * without a pin fails it, and so does a bean that changes a stored name.
 */
@QuarkusTest
@QuarkusTestResource(PostgresTestResource.class)
class StoredCommandNamesIT {

  private static final Path NAMES = Path.of("src/test/resources/stored-names.txt");

  @Inject VirtualThreadCommandBus commandBus;

  @Test
  void every_stored_command_name_is_kept() {
    StoredNamesAssertion.of(NAMES).commands(commandBus.commandTypes()).assertMatches();
  }
}
