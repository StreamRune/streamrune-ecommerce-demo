package org.streamrune.ecommerce.notifications;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.runtime.annotations.RegisterForReflection;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * What the native image needs for the sealed hierarchies, checked on the JVM on every build. A
 * native image answers {@code Class#getPermittedSubclasses()} only for a sealed type registered for
 * reflection itself, and StreamRune's startup checks walk the command root of every registered
 * decider. On Quarkus that registration is a {@code {"type": ...}} entry of the module's {@code
 * reachability-metadata.json}: {@code @RegisterForReflection} on a sealed type does not make the
 * image list its permitted subclasses.
 */
class NativeImageMetadataTest {

  private static final String METADATA =
      "/META-INF/native-image/org.streamrune.ecommerce/notifications-service/"
          + "reachability-metadata.json";

  @Test
  void listsTheSealedSupertypeOfEveryTypeRegisteredForReflection() throws Exception {
    Set<String> listed = new LinkedHashSet<>();
    try (InputStream in = NativeImageMetadataTest.class.getResourceAsStream(METADATA)) {
      assertThat(in).as(METADATA).isNotNull();
      for (JsonNode entry : new ObjectMapper().readTree(in).path("reflection")) {
        listed.add(entry.path("type").asText());
      }
    }
    RegisterForReflection registration =
        NotificationsWiring.class.getAnnotation(RegisterForReflection.class);
    assertThat(registration).as("@RegisterForReflection on NotificationsWiring").isNotNull();

    List<String> missing = new ArrayList<>();
    for (Class<?> type : registration.targets()) {
      for (Class<?> supertype : type.getInterfaces()) {
        if (supertype.isSealed() && !listed.contains(supertype.getName())) {
          missing.add(supertype.getName() + " (permits " + type.getName() + ")");
        }
      }
    }
    assertThat(missing).as("sealed supertypes missing from " + METADATA).isEmpty();
    assertThat(listed).contains(NotificationCommand.class.getName());
  }
}
