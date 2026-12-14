package org.streamrune.ecommerce.micronaut.config;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.test.StoredNamesAssertion;

/**
 * Pins the event and snapshot state names of the event type registry ({@code event_stream} and
 * {@code snapshot_store}) and the saga's name ({@code saga_state}, {@code saga_dead_letters}, saga
 * keys and correlation ids). Rows already stored carry these names, so a rename that changed one
 * would leave them unread; the test fails first and names the line that keeps the stored name.
 *
 * <p>The names are committed in {@code src/test/resources/stored-names.txt}. The command names of
 * the same file are compared by {@code StoredCommandNamesIT}, against the command bus the framework
 * builds in the running application.
 */
class StoredNamesTest {

  private static final Path NAMES = Path.of("src/test/resources/stored-names.txt");

  @Test
  void every_stored_event_state_and_saga_name_is_kept() {
    OrderFulfillmentSaga saga = new OrderFulfillmentSaga();

    StoredNamesAssertion.of(NAMES)
        .events(new StreamRuneFactory().eventTypeRegistry())
        .sagas(List.of(saga))
        .timeoutDeciders(List.of(saga))
        .assertMatches();
  }
}
