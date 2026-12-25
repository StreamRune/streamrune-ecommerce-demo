package org.streamrune.ecommerce.spring.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.projections.CustomerProjection;
import org.streamrune.ecommerce.projections.InventoryProjection;
import org.streamrune.ecommerce.projections.OrderProjection;
import org.streamrune.ecommerce.projections.ProductProjection;
import org.streamrune.postgres.JdbcProjectionRepository;
import org.streamrune.postgres.PostgresReadModelCheckpoints;
import org.streamrune.runtime.CacheAwareProjection;
import org.streamrune.runtime.CacheInvalidator;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;
import org.streamrune.spring.StreamRuneProperties;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * The Spring app wires its MultiProjectionRunner by hand (auto-discovery is off), so the delivery
 * mode rules are pinned on the same builder shape StreamRuneConfig#projectionRunner uses (each
 * registration reading and committing through the read-model store's checkpoint target), over an
 * in-memory store, and on the real StreamRuneConfig#projectionRunner bean method, over a read-model
 * store whose JdbcProjectionRepository and readmodel_checkpoint never open a connection.
 */
class ProjectionDeliveryModeWiringTest {

  record Ping(int n) implements DomainEvent {}

  /**
   * A BaseProjection over ANOTHER store, declared at-least-once: it runs beside the transactional
   * four and its rows land in its own store, never in the processor's.
   */
  static final class AuditMemProjection extends BaseProjection {
    AuditMemProjection(InMemoryProjectionRepository memory) {
      super(memory, "audit_mem");
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      for (var e : batch) {
        save(String.valueOf(e.globalOffset().value()), e.eventType().value());
      }
    }
  }

  /** A provider of a bean the context does not have, as the bean method gets one without it. */
  private static <T> ObjectProvider<T> noBean(Class<T> type) {
    return new DefaultListableBeanFactory().getBeanProvider(type);
  }

  private static CacheInvalidator invalidator() {
    // CachingQueryBus's only constructor is package-private; the demo builds it through the
    // builder and takes its invalidator from cacheInvalidator(), as StreamRuneConfig does.
    return org.streamrune.runtime.CachingQueryBus.builder()
        .delegate(new org.streamrune.runtime.SimpleQueryBus())
        .build()
        .cacheInvalidator();
  }

  /** A DataSource for a repository that the test never lets reach the database. */
  /** The framework's properties with nothing configured: the runner polls at the defaults. */
  private static StreamRuneProperties defaultProperties() {
    return new Binder(new MapConfigurationPropertySource(Map.of()))
        .bindOrCreate("streamrune", StreamRuneProperties.class);
  }

  private static DataSource unusedDataSource() {
    return (DataSource)
        Proxy.newProxyInstance(
            ProjectionDeliveryModeWiringTest.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "equals" -> proxy == args[0];
                  case "toString" ->
                      "unusedDataSource@" + Integer.toHexString(System.identityHashCode(proxy));
                  default ->
                      throw new UnsupportedOperationException(
                          "no database in this test: DataSource." + method.getName());
                });
  }

  /**
   * An in-memory read-model store: the repository is also its own checkpoints and its own
   * processor, as the PostgreSQL store's JdbcProjectionRepository and readmodel_checkpoint are.
   */
  private static ReadModelStore memoryStore(InMemoryProjectionRepository repository) {
    return ReadModelStore.of("memory", repository, repository, repository);
  }

  /** A read-model store over a JdbcProjectionRepository and readmodel_checkpoint, never opened. */
  private static ReadModelStore unopenedPostgresStore(JdbcProjectionRepository repository) {
    return ReadModelStore.of(
        "postgres", repository, new PostgresReadModelCheckpoints(unusedDataSource()), repository);
  }

  private static MultiProjectionRunner.Builder demoShape(
      InMemoryProjectionRepository processor, InMemoryEventStore events) {
    var invalidator = invalidator();
    CheckpointTarget target = memoryStore(processor).checkpointTarget();
    return MultiProjectionRunner.builder()
        .eventStore(events)
        .batchSize(10)
        .register(
            ProjectionName.of("products"),
            new CacheAwareProjection(new ProductProjection(processor), invalidator),
            ProjectionErrorStrategy.HALT,
            TRANSACTIONAL_LOCAL,
            target)
        .register(
            ProjectionName.of("orders"),
            new CacheAwareProjection(new OrderProjection(processor), invalidator),
            ProjectionErrorStrategy.HALT,
            TRANSACTIONAL_LOCAL,
            target)
        .register(
            ProjectionName.of("customers"),
            new CacheAwareProjection(new CustomerProjection(processor), invalidator),
            ProjectionErrorStrategy.HALT,
            TRANSACTIONAL_LOCAL,
            target)
        .register(
            ProjectionName.of("inventory"),
            new CacheAwareProjection(new InventoryProjection(processor), invalidator),
            ProjectionErrorStrategy.HALT,
            TRANSACTIONAL_LOCAL,
            target);
  }

  @Test
  void theDemoShape_buildsOverOneInMemoryProcessor() {
    assertThat(
            demoShape(
                    new InMemoryProjectionRepository(),
                    new InMemoryEventStore(
                        new StreamRuneConfig().eventTypeRegistry(), new InMemoryCryptoEngine()))
                .build())
        .isNotNull();
  }

  @Test
  void aTransactionalProjectionOverAnotherRepository_isRefused_namingBoth() {
    var processor = new InMemoryProjectionRepository();
    var other = new InMemoryProjectionRepository();
    assertThatThrownBy(
            () ->
                MultiProjectionRunner.builder()
                    .eventStore(
                        new InMemoryEventStore(
                            new StreamRuneConfig().eventTypeRegistry(), new InMemoryCryptoEngine()))
                    .register(
                        ProjectionName.of("orders"),
                        new OrderProjection(other),
                        ProjectionErrorStrategy.HALT,
                        TRANSACTIONAL_LOCAL,
                        memoryStore(processor).checkpointTarget())
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'orders' declares TRANSACTIONAL_LOCAL and writes to")
        .hasMessageContaining(InMemoryProjectionRepository.class.getName())
        .hasMessageContaining(String.valueOf(other.writeTargetIdentity()))
        .hasMessageContaining(String.valueOf(processor.writeTargetIdentity()))
        .hasMessageContaining("Pass the repository it writes to as the processor");
  }

  /**
   * The real bean method registers each of the four TRANSACTIONAL_LOCAL on the read-model store's
   * checkpoint target: built over a repository that is not the store's, that one projection is
   * refused. An AT_LEAST_ONCE_IDEMPOTENT registration would be accepted over any repository, so
   * this fails if one of the four is flipped.
   */
  @ParameterizedTest
  @ValueSource(strings = {"products", "orders", "customers", "inventory"})
  void theProjectionRunnerBean_refusesEachOfTheFour_overAnotherRepository(String name) {
    var processor = new JdbcProjectionRepository(unusedDataSource());
    var other = new JdbcProjectionRepository(unusedDataSource());
    assertThatThrownBy(
            () ->
                new StreamRuneConfig()
                    .projectionRunner(
                        new InMemoryEventStore(
                            new StreamRuneConfig().eventTypeRegistry(), new InMemoryCryptoEngine()),
                        unopenedPostgresStore(processor),
                        defaultProperties(),
                        AppendSignal.NOOP,
                        new ProductProjection("products".equals(name) ? other : processor),
                        new OrderProjection("orders".equals(name) ? other : processor),
                        new CustomerProjection("customers".equals(name) ? other : processor),
                        new InventoryProjection("inventory".equals(name) ? other : processor),
                        invalidator(),
                        noBean(SubscriptionLeadership.class),
                        noBean(SubscriptionHealthContributor.class),
                        StreamRuneTracing.NOOP))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'" + name + "' declares TRANSACTIONAL_LOCAL and writes to")
        .hasMessageContaining(String.valueOf(other.writeTargetIdentity()))
        .hasMessageContaining(String.valueOf(processor.writeTargetIdentity()));
  }

  @Test
  void anAtLeastOnceBaseProjectionOverMemory_runsBesideTheTransactionalFour_andWritesOnlyToMemory()
      throws Exception {
    var processor = new InMemoryProjectionRepository();
    var memory = new InMemoryProjectionRepository();
    var events =
        new InMemoryEventStore(SimpleEventTypeRegistry.builder().registerEvent(Ping.class).build());
    events.append(
        StreamId.of(ProductState.TYPE, AggregateId.of("p-1")),
        List.of(
            new EventEnvelope(
                GlobalOffset.initial(),
                StreamId.of(ProductState.TYPE, AggregateId.of("p-1")),
                new Version(1),
                new EventType("Ping"),
                new Ping(1),
                new EventMetadata(
                    IdGenerator.generateEventId(),
                    IdGenerator.generateCommandId(),
                    null,
                    CorrelationId.of("c"),
                    null,
                    null,
                    Instant.now()))),
        new Version(0));
    // An at-least-once projection that writes to a store of its own keeps its checkpoint apart
    // from the read-model store: the integrations route it to the subscription checkpoint.
    var subscriptionCheckpoints = new InMemoryOffsetStore();
    var runner =
        demoShape(processor, events)
            .register(
                ProjectionName.of("audit_mem"),
                new AuditMemProjection(memory),
                ProjectionErrorStrategy.HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                new CheckpointTarget(
                    "subscription_checkpoint",
                    subscriptionCheckpoints,
                    AtomicBatchProcessor.nonAtomicAtLeastOnce()))
            .build();
    runner.start();
    try (runner) {
      Awaitility.await()
          .atMost(Duration.ofSeconds(10))
          .until(
              () -> memory.findById(ProjectionName.of("audit_mem"), "1", String.class).isPresent());
    }
    assertThat(processor.hasReadModels(ProjectionName.of("audit_mem")))
        .as("nothing the at-least-once projection writes lands in the processor's store")
        .isFalse();
    assertThat(subscriptionCheckpoints.getLastOffset(ProjectionName.of("audit_mem")))
        .as("its checkpoint lives in the subscription checkpoints, not in the read-model store")
        .isEqualTo(GlobalOffset.of(1));
    assertThat(processor.committedOffset(ProjectionName.of("audit_mem")))
        .isEqualTo(GlobalOffset.initial());
  }
}
