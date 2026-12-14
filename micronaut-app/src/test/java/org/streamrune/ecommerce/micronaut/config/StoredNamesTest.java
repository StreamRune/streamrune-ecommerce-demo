package org.streamrune.ecommerce.micronaut.config;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandNames;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.runtime.DerivedCommandTypes;
import org.streamrune.test.StoredNamesAssertion;

/**
 * Pins every name the application stores data under: the command names (the command inbox, the
 * dead-letter queue and the audit log hold them), the event and snapshot state names of the event
 * type registry ({@code event_stream} and {@code snapshot_store}) and the saga's name ({@code
 * saga_state}, {@code saga_dead_letters}, saga keys and correlation ids). Rows already stored carry
 * these names, so a rename that changed one would leave them unread; the test fails first and names
 * the line that keeps the stored name.
 *
 * <p>The names are committed in {@code src/test/resources/stored-names.txt}. The framework builds
 * the command bus from the five decider registration beans and, with no {@code CommandNames} bean
 * in the application, names their commands by the default rule: the names {@link
 * DerivedCommandTypes} derives here from the same registrations.
 */
class StoredNamesTest {

  private static final Path NAMES = Path.of("src/test/resources/stored-names.txt");

  @Test
  void every_stored_name_is_kept() {
    StreamRuneFactory config = new StreamRuneFactory();
    OrderFulfillmentSaga saga = new OrderFulfillmentSaga();

    StoredNamesAssertion.of(NAMES)
        .commands(
            DerivedCommandTypes.from(
                List.of(
                    config.productDeciderRegistration(),
                    config.orderDeciderRegistration(),
                    config.customerDeciderRegistration(),
                    config.paymentDeciderRegistration(),
                    config.inventoryDeciderRegistration()),
                CommandNames.builder().build()))
        .events(config.eventTypeRegistry())
        .sagas(List.of(saga))
        .timeoutDeciders(List.of(saga))
        .assertMatches();
  }
}
