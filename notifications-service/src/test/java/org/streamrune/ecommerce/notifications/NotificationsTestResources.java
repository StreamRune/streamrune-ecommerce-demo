package org.streamrune.ecommerce.notifications;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.stream.Stream;
import org.testcontainers.rabbitmq.RabbitMQContainer;

/**
 * What the service needs to run in a test: a real RabbitMQ broker (Testcontainers) and a SQLite
 * file in a directory of its own, which the service creates at its start and this resource deletes
 * when the tests are done.
 */
public class NotificationsTestResources implements QuarkusTestResourceLifecycleManager {

  private RabbitMQContainer rabbit;

  private Path directory;

  @Override
  public Map<String, String> start() {
    // Generous: under the full build's parallel Testcontainers load the broker has taken about 40
    // seconds to start.
    rabbit =
        new RabbitMQContainer("rabbitmq:3-management").withStartupTimeout(Duration.ofSeconds(120));
    rabbit.start();
    try {
      directory = Files.createTempDirectory("notifications-test");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return Map.of(
        "rabbitmq.host", rabbit.getHost(),
        "rabbitmq.port", String.valueOf(rabbit.getAmqpPort()),
        "rabbitmq.username", rabbit.getAdminUsername(),
        "rabbitmq.password", rabbit.getAdminPassword(),
        "app.sqlite.path", directory.resolve("notifications.db").toString());
  }

  @Override
  public void stop() {
    if (rabbit != null) {
      rabbit.stop();
    }
    if (directory != null) {
      try (Stream<Path> files = Files.walk(directory)) {
        // Deepest first: a directory is deleted after what it holds.
        for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
          Files.deleteIfExists(file);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
