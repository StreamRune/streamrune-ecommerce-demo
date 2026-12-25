package org.streamrune.ecommerce.micronaut.config;

import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.order.Ordered;
import io.micronaut.runtime.event.annotation.EventListener;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.ecommerce.commands.order.OrderCancellationProcessManager;
import org.streamrune.ecommerce.commands.order.OrderShipmentProcessManager;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentState;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaTimeoutRunner;
import org.streamrune.runtime.SubscriptionHealthContributor;

/**
 * Micronaut lifecycle bean that wires and starts the e-commerce-specific polling subscriptions: the
 * order-fulfillment saga, the payment process manager, the order cancellation and order shipment
 * process managers, and the saga's timeout runner.
 *
 * <p>The subscriptions are app-specific (the framework has no knowledge of {@link
 * OrderFulfillmentSaga} or {@link PaymentProcessManager}), so they cannot be auto-started by {@link
 * org.streamrune.micronaut.StreamRuneLifecycle}. This bean mirrors the Spring wiring in {@code
 * StreamRuneConfig}: build a {@link PollingEventSubscription}, call {@code start()}, and stop it on
 * {@link ShutdownEvent}.
 *
 * <p>The saga runner itself is a bean ({@code StreamRuneFactory#orderFulfillmentSagaRunner}), so
 * that the framework starts its compensation retry sweeper and arms its key-age guard; this bean
 * only subscribes it to the event stream, with {@code sagaRunner(...)}: the subscription takes the
 * runner's lease ({@code "saga:" + saga type}) and holds it while it runs, so with more than one
 * backend on the database one of them delivers the saga's events, and the others stand by. The
 * timeout runner ({@code StreamRuneFactory#orderFulfillmentTimeoutRunner}) and the compensation
 * retry sweeper follow that lease: they act on the backend whose saga subscription leads. The
 * timeout runner is started after the saga subscription and stopped after it: closing the
 * subscription first gives the lease back, so the runner does not stop while this backend leads.
 *
 * <p>The subscriptions of the payment, order cancellation and order shipment process managers each
 * deliver under a lease named after them, {@code payment-process-manager}, {@code
 * order-cancellation} and {@code order-shipment}, over the same leadership ({@code
 * SubscriptionLeadership.NOOP} when single-active-consumer leadership is off: every backend then
 * delivers). Every subscription registers with the {@link SubscriptionHealthContributor}, so the
 * health check lists it with its {@code role}: {@code LEADING} or {@code STANDBY}. Every
 * subscription also takes the integration's {@link StreamRuneTracing} bean, and starts a {@code
 * subscription/<name>/deliver} span for each batch it delivers.
 *
 * <p>An append wakes every subscription through the framework's {@link AppendSignal}: this bean
 * hands it to the process managers' subscriptions, and the saga's takes it from its runner. The
 * polling interval of 500 ms covers a notification that got lost, and it spaces a standby's
 * attempts to take the lease. The saga states {@code startAt(BEGINNING)}: on a database it has
 * never run on it begins at the first event, because every order of this shop is its to fulfill.
 * The framework asks for this decision, because a saga that begins on history sends commands for
 * every past event.
 *
 * <p>It also starts and closes the demo's own {@link DeadLetterRetryRunner} (see {@code
 * StreamRuneFactory#deadLetterRetryRunner}): an application-supplied runner replaces the
 * framework's, and the framework starts only runners it built itself.
 *
 * <p>Startup ordering: Micronaut fires {@link StartupEvent} once all beans are ready, which is
 * after {@code StreamRuneLifecycle} has started the projection runner and outbox poller. All
 * injected collaborators (EventStore, OffsetStore, the saga runner) are fully initialised before
 * these subscriptions start. The framework applies the inbox retention window to the saga runner in
 * its own {@code StartupEvent} listener; {@link #getOrder()} places this listener after it, so the
 * runner's key-age guard is armed before its subscription delivers the first event, and before the
 * framework's saga parallelism check, which needs the saga's subscription built.
 */
@Singleton
public class EcommerceSubscriptionLifecycle
    implements ApplicationEventListener<StartupEvent>, Ordered {

  private static final Logger LOG = LoggerFactory.getLogger(EcommerceSubscriptionLifecycle.class);

  private final EventStore eventStore;

  /**
   * The event store's subscription checkpoints ({@code subscription_checkpoint}), where these
   * subscriptions keep their positions.
   */
  private final OffsetStore offsetStore;

  private final SagaRunner<OrderFulfillmentState> orderFulfillmentSagaRunner;
  private final SagaTimeoutRunner<OrderFulfillmentState> orderFulfillmentTimeoutRunner;
  private final PaymentProcessManager paymentProcessManager;
  private final OrderCancellationProcessManager orderCancellationProcessManager;
  private final OrderShipmentProcessManager orderShipmentProcessManager;
  private final DeadLetterRetryRunner deadLetterRetryRunner;
  private final SubscriptionLeadership leadership;

  /**
   * Wakes the subscriptions when an event is appended. The framework's bean listens for the event
   * store's {@code NOTIFY}.
   */
  private final AppendSignal appendSignal;

  private final SubscriptionHealthContributor health;
  private final StreamRuneTracing tracing;

  private PollingEventSubscription orderFulfillmentSagaSubscription;
  private PollingEventSubscription paymentProcessSubscription;
  private PollingEventSubscription orderCancellationSubscription;
  private PollingEventSubscription orderShipmentSubscription;

  public EcommerceSubscriptionLifecycle(
      EventStore eventStore,
      OffsetStore offsetStore,
      SagaRunner<OrderFulfillmentState> orderFulfillmentSagaRunner,
      SagaTimeoutRunner<OrderFulfillmentState> orderFulfillmentTimeoutRunner,
      PaymentProcessManager paymentProcessManager,
      OrderCancellationProcessManager orderCancellationProcessManager,
      OrderShipmentProcessManager orderShipmentProcessManager,
      DeadLetterRetryRunner deadLetterRetryRunner,
      @Nullable SubscriptionLeadership leadership,
      AppendSignal appendSignal,
      SubscriptionHealthContributor health,
      StreamRuneTracing tracing) {
    this.eventStore = eventStore;
    this.offsetStore = offsetStore;
    this.orderFulfillmentSagaRunner = orderFulfillmentSagaRunner;
    this.orderFulfillmentTimeoutRunner = orderFulfillmentTimeoutRunner;
    this.paymentProcessManager = paymentProcessManager;
    this.orderCancellationProcessManager = orderCancellationProcessManager;
    this.orderShipmentProcessManager = orderShipmentProcessManager;
    this.deadLetterRetryRunner = deadLetterRetryRunner;
    this.leadership = leadership != null ? leadership : SubscriptionLeadership.NOOP;
    this.appendSignal = appendSignal;
    this.health = health;
    this.tracing = tracing;
  }

  /**
   * After the framework's configurers, its startup validators and its own runner starters, so the
   * demo's subscriptions start on a validated, configured app; and before the framework's saga
   * parallelism check ({@code SagaParallelismStartupCheck}, at {@link Ordered#LOWEST_PRECEDENCE}),
   * which runs last: it reads the subscriptions each saga runner is bound to, so the saga's
   * subscription must be built when it runs. Its startup line then names the subscription, and a
   * {@code streamrune.saga.subscriptions.order-fulfillment-saga.parallelism} key names a known one.
   * The listeners that set no order, the demo's {@code SeedDataRunner} among them, run after this
   * one.
   */
  @Override
  public int getOrder() {
    return Ordered.LOWEST_PRECEDENCE - 100;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    // Order-fulfillment saga subscription — mirrors Spring's orderFulfillmentSagaSubscription bean.
    orderFulfillmentSagaSubscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("order-fulfillment-saga"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(java.time.Duration.ofMillis(500)))
            // Delivers under the saga runner's lease, and takes it.
            .sagaRunner(orderFulfillmentSagaRunner)
            // Every order of this shop is the saga's to fulfill, from the first event on.
            .startAt(StartPosition.BEGINNING)
            .healthContributor(health)
            .tracing(tracing)
            .build();
    orderFulfillmentSagaSubscription.start();
    LOG.info("StreamRune: started order-fulfillment-saga subscription");

    // The saga's deadline: compensates a fulfillment that has not ended in time.
    orderFulfillmentTimeoutRunner.start();
    LOG.info("StreamRune: started the order-fulfillment saga's timeout runner");

    // Payment process manager subscription — mirrors Spring's paymentProcessSubscription bean.
    paymentProcessSubscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("payment-process-manager"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(java.time.Duration.ofMillis(500)))
            .appendSignal(appendSignal)
            .listener(paymentProcessManager)
            .leadership(leadership)
            .healthContributor(health)
            .tracing(tracing)
            .build();
    paymentProcessSubscription.start();
    LOG.info("StreamRune: started payment-process-manager subscription");

    // The undo of every cancelled order and the commit of every shipped one — mirror Spring's
    // orderCancellationSubscription and orderShipmentSubscription beans.
    orderCancellationSubscription =
        processManagerSubscription(
            OrderCancellationProcessManager.SUBSCRIPTION_NAME, orderCancellationProcessManager);
    orderShipmentSubscription =
        processManagerSubscription(
            OrderShipmentProcessManager.SUBSCRIPTION_NAME, orderShipmentProcessManager);

    // The demo's own dead-letter retry runner: the framework does not start an application's.
    deadLetterRetryRunner.start();
    LOG.info("StreamRune: started the demo's DeadLetterRetryRunner");
  }

  /**
   * Micronaut publishes {@link ShutdownEvent} before it destroys the first bean, so the connection
   * pool is still open and every subscription gives its lease back: the next start, or another
   * backend, leads at once. The framework stops its own runners, the leadership and the command bus
   * after the listeners of the application. A {@code @PreDestroy} method would run after that: the
   * subscriptions would go on without their leases, and their commands would be refused.
   */
  @EventListener
  void onShutdown(ShutdownEvent event) {
    closeQuietly(deadLetterRetryRunner, "DeadLetterRetryRunner");
    closeQuietly(orderShipmentSubscription, "order-shipment subscription");
    orderShipmentSubscription = null;
    closeQuietly(orderCancellationSubscription, "order-cancellation subscription");
    orderCancellationSubscription = null;
    closeQuietly(paymentProcessSubscription, "payment-process-manager subscription");
    paymentProcessSubscription = null;
    // The saga subscription first: closing it gives the saga's lease back, and the timeout runner
    // that follows the lease then stops on a backend that does not lead.
    closeQuietly(orderFulfillmentSagaSubscription, "order-fulfillment-saga subscription");
    orderFulfillmentSagaSubscription = null;
    closeQuietly(orderFulfillmentTimeoutRunner, "order-fulfillment saga's timeout runner");
  }

  /** A started subscription that feeds the listener under a lease named after the subscription. */
  private PollingEventSubscription processManagerSubscription(
      String name, org.streamrune.core.subscription.EventListener listener) {
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(name))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(java.time.Duration.ofMillis(500)))
            .appendSignal(appendSignal)
            .listener(listener)
            .leadership(leadership)
            .healthContributor(health)
            .tracing(tracing)
            .build();
    subscription.start();
    LOG.info("StreamRune: started {} subscription", name);
    return subscription;
  }

  private static void closeQuietly(AutoCloseable closeable, String name) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
      LOG.info("StreamRune: stopped {}", name);
    } catch (Exception e) {
      LOG.warn("StreamRune: failed to stop {}", name, e);
    }
  }
}
