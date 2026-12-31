package org.streamrune.ecommerce.micronaut;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.postgres.PostgresEventStoreFactory;

/** Gives an empty database the event-store schema and one event, two days old. */
final class StoredHistory {

  private StoredHistory() {}

  static void in(String url, String user, String password) {
    var dataSource = new PGSimpleDataSource();
    dataSource.setUrl(url);
    dataSource.setUser(user);
    dataSource.setPassword(password);
    var stream = StreamId.of(ProductState.TYPE, AggregateId.of("p-old"));
    var created =
        new ProductEvent.ProductCreated(
            "p-old", "Lamp", null, "Home", new Money(BigDecimal.TEN, "USD"));
    var metadata =
        new EventMetadata(
            IdGenerator.generateEventId(),
            IdGenerator.generateCommandId(),
            null,
            IdGenerator.generateCorrelationId(),
            null,
            null,
            Instant.now().minus(Duration.ofDays(2)));
    new PostgresEventStoreFactory(
            dataSource,
            SimpleEventTypeRegistry.builder().registerSealed(ProductEvent.class).build())
        .initializeSchema()
        .create()
        .append(
            stream,
            List.of(
                new EventEnvelope(
                    GlobalOffset.initial(),
                    stream,
                    new Version(1),
                    new EventType("ProductCreated"),
                    created,
                    metadata)),
            Version.initial());
  }
}
