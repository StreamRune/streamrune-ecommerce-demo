package org.streamrune.ecommerce.notifications;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.quarkus.runtime.annotations.RegisterForReflection;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.sql.DataSource;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.ecommerce.notifications.NotificationCommand.RecordNotification;
import org.streamrune.runtime.DeciderRegistration;

/**
 * The beans the StreamRune Quarkus integration cannot know: the SQLite file, the event names, the
 * decider and the projection. {@code streamrune.backend=sqlite} in {@code application.properties}
 * makes the integration build every store on the {@link DataSource} produced here; the command bus,
 * the event store and the projection runner are the integration's.
 *
 * <p>The records StreamRune reads and writes as JSON are registered for reflection, which a native
 * image needs. The two sealed roots are listed in {@code
 * META-INF/native-image/org.streamrune.ecommerce/notifications-service/reachability-metadata.json}
 * instead: only that entry makes a native image list a root's permitted subclasses, which the
 * framework reads at startup.
 */
@ApplicationScoped
@RegisterForReflection(
    targets = {
      NotificationCommand.RecordNotification.class,
      NotificationEvent.NotificationRecorded.class,
      NotificationState.class,
      ReceivedNotification.class
    })
public class NotificationsWiring {

  /**
   * The SQLite file as a HikariCP pool. The URL carries the settings the SQLite backend reads back
   * at startup and refuses to start without: the WAL journal, a sync of every commit, foreign keys,
   * a 5-second wait for the write lock, write transactions that take the lock when they begin, and
   * deleted content overwritten. HikariCP hands out connections in autocommit mode, which the
   * backend requires too. Four connections: the backend holds one for its writes, the reads take
   * the others. The pool names its driver, so HikariCP creates it instead of asking {@code
   * DriverManager}: a Quarkus native image is built without the service loader that would make the
   * driver known there, and on the JVM {@code DriverManager} hands a driver only to the class
   * loader that registered it.
   */
  @Produces
  @Singleton
  DataSource dataSource(@ConfigProperty(name = "app.sqlite.path") String path) {
    return pool(Path.of(path));
  }

  void closeDataSource(@Disposes DataSource dataSource) {
    ((HikariDataSource) dataSource).close();
  }

  /** The pool on {@code file}, whose directory is created when it is missing. */
  static HikariDataSource pool(Path file) {
    Path absolute = file.toAbsolutePath();
    try {
      Files.createDirectories(absolute.getParent());
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot create the directory of " + absolute, e);
    }
    HikariConfig config = new HikariConfig();
    config.setPoolName("notifications-sqlite");
    config.setDriverClassName("org.sqlite.JDBC");
    config.setJdbcUrl(
        "jdbc:sqlite:file:"
            + absolute
            + "?journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
            + "&transaction_mode=IMMEDIATE&secure_delete=true");
    config.setMaximumPoolSize(4);
    return new HikariDataSource(config);
  }

  /** The name each event and the aggregate state are stored under. */
  @Produces
  @Singleton
  EventTypeRegistry eventTypeRegistry() {
    return eventTypes();
  }

  static EventTypeRegistry eventTypes() {
    return SimpleEventTypeRegistry.builder()
        .registerSealed(NotificationEvent.class)
        .registerState("NotificationState", NotificationState.class)
        .build();
  }

  /** The notification decider, one stream per outbox entry id. */
  @Produces
  @Singleton
  DeciderRegistration<NotificationCommand, NotificationState, NotificationEvent> notifications() {
    return registration();
  }

  static DeciderRegistration<NotificationCommand, NotificationState, NotificationEvent>
      registration() {
    return new DeciderRegistration<>(
        NotificationState.TYPE,
        NotificationCommand.class,
        command ->
            switch (command) {
              case RecordNotification c -> AggregateId.of(c.entryId());
            },
        new NotificationDecider());
  }

  /**
   * The read model of {@code GET /received}, over the integration's {@link ProjectionRepository}:
   * the SQLite read-model store, where the projection's checkpoint commits with its rows.
   */
  @Produces
  @Singleton
  ReceivedNotificationsProjection receivedNotifications(ProjectionRepository repository) {
    return new ReceivedNotificationsProjection(repository);
  }

  /**
   * The index of {@code GET /received}'s read, newest first, over a table the service never trims;
   * the integration declares it on the read-model store at startup.
   */
  @Produces
  @Singleton
  ProjectionIndex receivedNewestFirst() {
    return ProjectionIndex.forSort(
        ProjectionName.of(ReceivedNotificationsProjection.NAME),
        Sort.by("receivedAt", SortDirection.DESC));
  }
}
