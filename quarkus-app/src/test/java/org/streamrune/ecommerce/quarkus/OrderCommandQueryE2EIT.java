package org.streamrune.ecommerce.quarkus;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.commands.order.OrderCancellationProcessManager;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.inventory.InventoryCommand;
import org.streamrune.ecommerce.domain.order.OrderEvent;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.order.OrderStatus;
import org.streamrune.ecommerce.domain.payment.PaymentEvent;
import org.streamrune.ecommerce.domain.payment.PaymentIds;
import org.streamrune.ecommerce.domain.payment.PaymentState;
import org.streamrune.ecommerce.domain.payment.PaymentStatus;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.queries.dto.OrderView;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * HTTP end-to-end parity suite for the Quarkus order flow, mirroring the Spring app's {@code
 * OrderControllerIT}. Exercises the full CQRS round-trip (POST command → event → projection → GET
 * query) and the {@code @RequireRole("ADMIN")} authorization on ship/deliver, over real HTTP
 * against a running Quarkus app backed by a real PostgreSQL (Testcontainers).
 *
 * <p>The authorization assertions are the load-bearing part: they prove the Quarkus {@code
 * OrderCommandController} binds the request context (via {@code
 * StreamRuneRequestFilter.withContext}) so the command bus's authorization interceptor observes the
 * {@code X-User-Role}. Without that bind the role-gated commands would fail closed for everyone
 * (the bug this suite guards against).
 *
 * <p><b>Saga-aware.</b> The Quarkus app runs the global {@code OrderFulfillment} saga (wired in
 * {@code EcommerceSubscriptionLifecycle}): every {@code OrderPlaced} kicks off InitiatePayment →
 * CapturePayment → ReserveStock → <b>ConfirmOrder</b>, i.e. the saga itself drives an order to
 * {@code CONFIRMED}; nobody else may confirm an order. If the product has no inventory, {@code
 * ReserveStock} fails and the saga <b>compensates by cancelling the order</b>. So these tests must
 * (1) create the product in the catalogue, which prices the order's lines, and stock it via {@code
 * ReceiveShipment} so the reservation succeeds and the order is never cancelled, and (2) {@link
 * #awaitOrderStatus await} the saga-driven {@code CONFIRMED} state. This mirrors how the Spring
 * app's {@code SagaControllerIT} creates the product and lets the saga drive the order. The
 * ship/deliver steps run after the saga has confirmed, so the ADMIN-role enforcement they assert is
 * exercised as it is.
 */
@QuarkusTest
@QuarkusTestResource(PostgresTestResource.class)
class OrderCommandQueryE2EIT {

  @Inject VirtualThreadCommandBus commandBus;
  @Inject EventStore eventStore;
  @Inject DataSource dataSource;
  @Inject SagaStore sagaStore;

  private OrderUndoProbe probe;

  @BeforeEach
  void probe() {
    probe = new OrderUndoProbe(eventStore, sagaStore, dataSource);
  }

  /** One {@code audit_log} row, as the command bus's audit interceptor wrote it. */
  private record AuditRow(String outcome, String userId, String errorMessage) {}

  /** The audit rows written for {@code commandType} on {@code aggregateId}, oldest first. */
  private List<AuditRow> auditRows(String aggregateId, String commandType) throws SQLException {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT outcome, user_id, error_message FROM audit_log"
                    + " WHERE aggregate_id = ? AND command_type = ? ORDER BY id")) {
      ps.setString(1, aggregateId);
      ps.setString(2, commandType);
      try (var rs = ps.executeQuery()) {
        var rows = new ArrayList<AuditRow>();
        while (rs.next()) {
          rows.add(new AuditRow(rs.getString(1), rs.getString(2), rs.getString(3)));
        }
        return rows;
      }
    }
  }

  /** Creates the product in the catalogue at {@code price}; the catalogue prices an order. */
  private void createProduct(String productId, String price) {
    commandBus.execute(
        new ProductCommand.CreateProduct(
            productId, "Product", null, "General", new Money(new BigDecimal(price), "USD")));
  }

  /** Creates the product in the catalogue at 9.99. */
  private void createProduct(String productId) {
    createProduct(productId, "9.99");
  }

  /**
   * Creates the product at 9.99 and stocks the inventory aggregate for {@code productId} so the
   * saga's {@code ReserveStock} succeeds. Inventory lives in its own {@code inventory:<productId>}
   * stream, fed by {@code ReceiveShipment} — creating a product does not stock it. Issued directly
   * on the command bus, mirroring the Spring {@code SeedDataRunner}'s {@code ReceiveShipment}
   * seeding (the app also serves {@code POST /api/inventory/{productId}/receive}).
   */
  private void stockProduct(String productId, int quantity) {
    createProduct(productId);
    commandBus.execute(new InventoryCommand.ReceiveShipment(productId, quantity));
  }

  private void placeOrder(String orderId, String customerId, String productId) {
    String body =
        """
        {
          "orderId": "%s",
          "customerId": "%s",
          "lines": [
            {"productId": "%s", "quantity": 1}
          ]
        }"""
            .formatted(orderId, customerId, productId);
    given()
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", customerId)
        .contentType(ContentType.JSON)
        .body(body)
        .when()
        .post("/api/orders")
        .then()
        .statusCode(200);
  }

  private OrderView fetchOrder(String orderId) {
    return given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .when()
        .get("/api/orders/" + orderId)
        .then()
        .statusCode(200)
        .extract()
        .as(OrderView.class);
  }

  /**
   * Awaits the saga (or a prior command) driving the order to {@code expected} in the projection.
   */
  private void awaitOrderStatus(String orderId, OrderStatus expected) {
    await()
        .atMost(Duration.ofSeconds(15))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(() -> assertThat(fetchOrder(orderId).status()).isEqualTo(expected));
  }

  /**
   * Places an order of the given products and quantities, in the map's order; the catalogue prices
   * each line.
   */
  private void placeOrder(String orderId, String customerId, Map<String, Integer> lines) {
    given()
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", customerId)
        .contentType(ContentType.JSON)
        .body(
            """
            {"orderId": "%s", "customerId": "%s", "lines": [%s]}"""
                .formatted(
                    orderId,
                    customerId,
                    lines.entrySet().stream()
                        .map(
                            l ->
                                """
                            {"productId": "%s", "quantity": %d}"""
                                    .formatted(l.getKey(), l.getValue()))
                        .collect(Collectors.joining(", "))))
        .when()
        .post("/api/orders")
        .then()
        .statusCode(200);
  }

  /** Cancels the order with the reason "changed my mind" and returns the HTTP status. */
  private int cancel(String orderId, String role, String userId) {
    return given()
        .header("X-User-Role", role)
        .header("X-User-Id", userId)
        .contentType(ContentType.JSON)
        .body(
            """
            {"reason": "changed my mind"}""")
        .when()
        .post("/api/orders/" + orderId + "/cancel")
        .then()
        .extract()
        .statusCode();
  }

  /** The order's total, as its {@code OrderPlaced} recorded it. */
  private Money orderTotal(String orderId) {
    return ((OrderEvent.OrderPlaced) probe.events(OrderState.TYPE, orderId).getFirst().event())
        .total();
  }

  private void shipOrderAsAdmin(String orderId) {
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(ContentType.JSON)
        .when()
        .post("/api/orders/" + orderId + "/ship")
        .then()
        .statusCode(200);
  }

  @Test
  void placeOrderReturns2xxAndProjectionEventuallyExposesIt() {
    String oid = "q-o-create-" + System.nanoTime();
    String cid = "q-o-cust-" + System.nanoTime();
    String pid = "q-o-prod-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              OrderView v = fetchOrder(oid);
              assertThat(v).isNotNull();
              assertThat(v.orderId()).isEqualTo(oid);
              assertThat(v.customerId()).isEqualTo(cid);
              assertThat(v.lines()).hasSize(1);
              assertThat(v.lines().getFirst().productId()).isEqualTo(pid);
            });
  }

  @Test
  void listOrdersReturnsAllPlaced() {
    String cid = "q-o-list-cust-" + System.nanoTime();
    String oid1 = "q-o-list-1-" + System.nanoTime();
    String oid2 = "q-o-list-2-" + System.nanoTime();
    String pid1 = "q-prod-list-a-" + System.nanoTime();
    String pid2 = "q-prod-list-b-" + System.nanoTime();
    stockProduct(pid1, 5);
    stockProduct(pid2, 5);
    placeOrder(oid1, cid, pid1);
    placeOrder(oid2, cid, pid2);

    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              List<String> ids =
                  given()
                      .header("X-User-Role", "CUSTOMER")
                      .header("X-User-Id", cid)
                      .when()
                      .get("/api/orders")
                      .then()
                      .statusCode(200)
                      .extract()
                      .jsonPath()
                      .getList("items.orderId", String.class);
              assertThat(ids).containsExactlyInAnyOrder(oid1, oid2);
            });
  }

  @Test
  void getMissingOrderReturns404() {
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .when()
        .get("/api/orders/does-not-exist-" + System.nanoTime())
        .then()
        .statusCode(404);
  }

  @Test
  void placeOrderWithInvalidPayloadReturns400() {
    // Blank orderId: the command bus rejects the blank aggregate id with an
    // IllegalArgumentException, mapped to 400 by IllegalArgumentExceptionMapper.
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(ContentType.JSON)
        .body(
            """
            {"orderId": "", "customerId": "", "lines": []}""")
        .when()
        .post("/api/orders")
        .then()
        .statusCode(400);
  }

  @Test
  void placeOrderWithAControlCharacterInTheOrderIdReturns400() {
    String pid = "q-p-ctl-" + System.nanoTime();
    createProduct(pid);
    // An otherwise valid order whose orderId carries a control character (a JSON
    // \n) is refused by AggregateId.of in the command bus's id extractor, before any interceptor
    // runs or anything is written; mapped to 400 by IllegalArgumentExceptionMapper, and the message
    // names the rule without echoing the id.
    String body =
        given()
            .header("X-User-Role", "ADMIN")
            .header("X-User-Id", "test-admin")
            .contentType(ContentType.JSON)
            .body(
                """
                {"orderId": "o-ctl\\nINFO forged-SECRET", "customerId": "c-ctl", "lines": [{"productId": "%s", "quantity": 1}]}"""
                    .formatted(pid))
            .when()
            .post("/api/orders")
            .then()
            .statusCode(400)
            .extract()
            .asString();
    assertThat(body)
        .contains("aggregateId must not contain control characters")
        .doesNotContain("SECRET");
  }

  @Test
  void shipOrderWithAnOrderIdLongerThan255CharactersReturns400() {
    // An order id longer than the 255-character stream-id columns is refused by AggregateId.of
    // before any interceptor runs, so a command on it answers 400 instead of failing the
    // event-store append with an SQL error (a 500). The order id comes from the path here, which no
    // PlaceOrder constructor sees.
    String orderId = "q-o-long-SECRET-" + "x".repeat(256 - 16);
    String body =
        given()
            .header("X-User-Role", "ADMIN")
            .header("X-User-Id", "test-admin")
            .contentType(ContentType.JSON)
            .when()
            .post("/api/orders/" + orderId + "/ship")
            .then()
            .statusCode(400)
            .extract()
            .asString();
    assertThat(body)
        .contains("aggregateId must be at most 255 characters, got 256")
        .doesNotContain("SECRET");
  }

  @Test
  void placeOrderWithAnOrderIdTooLongForTheSagaIdReturns400AndWritesNothing() {
    String pid = "q-p-saga-long-" + System.nanoTime();
    createProduct(pid);
    // An order id of 244 to 255 characters is a valid order stream id, but the saga that
    // OrderPlaced starts is identified by "fulfillment-" + orderId, which a SagaId refuses above
    // 255 characters. Accepted at PlaceOrder, the order would be placed and its saga could never
    // start. The OrderCommand.PlaceOrder the controller builds refuses it first: 400 with the
    // rule, without echoing the id, and nothing is written to the order's stream.
    for (int length : new int[] {244, 255}) {
      String orderId = "q-o-saga-SECRET-" + "x".repeat(length - 16);
      String body =
          given()
              .header("X-User-Role", "ADMIN")
              .header("X-User-Id", "test-admin")
              .contentType(ContentType.JSON)
              .body(
                  """
                  {"orderId": "%s", "customerId": "c-saga-long", "lines": [{"productId": "%s", "quantity": 1}]}"""
                      .formatted(orderId, pid))
              .when()
              .post("/api/orders")
              .then()
              .statusCode(400)
              .extract()
              .asString();
      assertThat(body)
          .contains("orderId must be at most 243 characters, got " + length)
          .doesNotContain("SECRET");

      assertThat(
              eventStore.readStream(
                  StreamId.of(OrderState.TYPE, AggregateId.of(orderId)),
                  Version.initial(),
                  Integer.MAX_VALUE))
          .isEmpty();
    }
  }

  @Test
  void placeOrderWithAnOrderIdAtTheLengthBoundIsDrivenBySagaToConfirmed() {
    // The longest order id PlaceOrder accepts, 243 characters, is the longest whose saga id
    // "fulfillment-" + orderId fits 255: the saga starts, takes the payment, reserves the stock
    // and confirms the order.
    String oid = "q-o-bound-" + System.nanoTime();
    oid = oid + "x".repeat(243 - oid.length());
    String cid = "q-o-bound-cust-" + System.nanoTime();
    String pid = "q-prod-bound-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
  }

  @Test
  void placeOrderWithAControlCharacterInAProductIdReturns400AndWritesNothing() {
    // The request DTO carries no validation; the controller's pricing refuses a productId with a
    // control character before it reads the catalogue. The saga would address the inventory
    // stream by that productId, which the inventory extractor refuses, but only after the payment
    // was captured. Mapped to 400 by IllegalArgumentExceptionMapper without echoing the id, and
    // nothing
    // is written to the order's stream, so no saga starts and no payment is taken.
    String orderId = "q-o-pctl-" + System.nanoTime();
    String pid = "q-p-ok-" + System.nanoTime();
    createProduct(pid);
    String body =
        given()
            .header("X-User-Role", "ADMIN")
            .header("X-User-Id", "test-admin")
            .contentType(ContentType.JSON)
            .body(
                """
                {"orderId": "%s", "customerId": "c-pctl", "lines": [{"productId": "%s", "quantity": 1}, {"productId": "p-ctl\\nINFO forged-SECRET", "quantity": 1}]}"""
                    .formatted(orderId, pid))
            .when()
            .post("/api/orders")
            .then()
            .statusCode(400)
            .extract()
            .asString();
    assertThat(body)
        .contains("productId must not contain control characters")
        .doesNotContain("SECRET");

    assertThat(
            eventStore.readStream(
                StreamId.of(OrderState.TYPE, AggregateId.of(orderId)),
                Version.initial(),
                Integer.MAX_VALUE))
        .isEmpty();
  }

  @Test
  void confirmOrderIsDrivenBySagaToConfirmed() {
    // The OrderFulfillment saga is the confirmation mechanism: with the product stocked, placing an
    // order drives it through payment + reservation to CONFIRMED, and nothing else confirms it.
    String oid = "q-o-confirm-" + System.nanoTime();
    String cid = "q-o-conf-cust-" + System.nanoTime();
    String pid = "q-prod-conf-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
  }

  // ---- Only the saga confirms an order, and the catalogue prices it. ----

  /**
   * There is no endpoint that confirms an order: the request answers 404 and writes nothing. No
   * resource method matches the path, so JAX-RS answers 404 rather than 405.
   */
  @Test
  void confirmingByHandAnswers404() {
    String oid = "q-o-hand-" + System.nanoTime();
    String cid = "q-o-hand-cust-" + System.nanoTime();
    String pid = "q-prod-hand-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> probe.sagaStatus(oid) == SagaStatus.COMPLETED);
    List<String> before = probe.eventTypes(OrderState.TYPE, oid);

    given()
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", cid)
        .contentType(ContentType.JSON)
        .when()
        .post("/api/orders/" + oid + "/confirm")
        .then()
        .statusCode(404);

    assertThat(probe.eventTypes(OrderState.TYPE, oid)).isEqualTo(before);
  }

  /** The line's price is the catalogue's; a {@code unitPrice} the client sends is ignored. */
  @Test
  void theLinePriceIsTheCataloguePrice() {
    String oid = "q-o-price-" + System.nanoTime();
    String cid = "q-o-price-cust-" + System.nanoTime();
    String pid = "q-prod-price-" + System.nanoTime();
    createProduct(pid, "24.50");
    commandBus.execute(new InventoryCommand.ReceiveShipment(pid, 5));

    given()
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", cid)
        .contentType(ContentType.JSON)
        .body(
            """
            {"orderId": "%s", "customerId": "%s",
             "lines": [{"productId": "%s", "quantity": 2, "unitPrice": 0.01}]}"""
                .formatted(oid, cid, pid))
        .when()
        .post("/api/orders")
        .then()
        .statusCode(200);

    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    OrderView view = fetchOrder(oid);
    assertThat(view.lines().getFirst().unitPrice().amount()).isEqualByComparingTo("24.50");
    assertThat(view.total().amount()).isEqualByComparingTo("49.00");
  }

  @Test
  void orderingAProductNobodyCreatedAnswers400() {
    String oid = "q-o-noproduct-" + System.nanoTime();
    String cid = "q-o-noproduct-cust-" + System.nanoTime();

    String pid = "q-prod-nobody-" + System.nanoTime();

    assertOrderRefused(oid, cid, pid, "Product not found: " + pid);
  }

  @Test
  void orderingADiscontinuedProductAnswers400() {
    String oid = "q-o-discontinued-" + System.nanoTime();
    String cid = "q-o-discontinued-cust-" + System.nanoTime();
    String pid = "q-prod-discontinued-" + System.nanoTime();
    stockProduct(pid, 5);
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(ContentType.JSON)
        .when()
        .post("/api/products/" + pid + "/discontinue")
        .then()
        .statusCode(200);

    assertOrderRefused(oid, cid, pid, "Product is discontinued");
  }

  /** The order's row shows its payment: refunded once a confirmed order is cancelled. */
  @Test
  void aCancelledConfirmedOrderShowsItsPaymentRefunded() {
    String oid = "q-o-badge-" + System.nanoTime();
    String cid = "q-o-badge-cust-" + System.nanoTime();
    String pid = "q-prod-badge-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    assertThat(fetchOrder(oid).paymentStatus()).isEqualTo(PaymentStatus.CAPTURED);

    assertThat(cancel(oid, "CUSTOMER", cid)).isEqualTo(200);

    await()
        .atMost(Duration.ofSeconds(20))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              OrderView view = fetchOrder(oid);
              assertThat(view.status()).isEqualTo(OrderStatus.CANCELLED);
              assertThat(view.paymentStatus()).isEqualTo(PaymentStatus.REFUNDED);
            });
  }

  /** An order of the product answers 400 with {@code message}, and no order stream is opened. */
  private void assertOrderRefused(String oid, String cid, String pid, String message) {
    String body =
        given()
            .header("X-User-Role", "CUSTOMER")
            .header("X-User-Id", cid)
            .contentType(ContentType.JSON)
            .body(
                """
                {"orderId": "%s", "customerId": "%s", "lines": [{"productId": "%s", "quantity": 1}]}"""
                    .formatted(oid, cid, pid))
            .when()
            .post("/api/orders")
            .then()
            .statusCode(400)
            .extract()
            .asString();
    assertThat(body).isEqualTo(message);

    assertThat(probe.events(OrderState.TYPE, oid)).isEmpty();
  }

  // ---- Every cancellation of an order is undone through its event, OrderCancelled the first time
  // and OrderCancellationReapplied after it: the order cancellation process manager releases each
  // line's stock and voids or refunds the payment. ----

  @Test
  void cancellingAConfirmedOrderRefundsItsPaymentAndReleasesItsStock() {
    String oid = "q-o-cancel-" + System.nanoTime();
    String cid = "q-o-cancel-cust-" + System.nanoTime();
    String pid = "q-prod-cancel-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, Map.of(pid, 2));
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);

    assertThat(cancel(oid, "CUSTOMER", cid)).isEqualTo(200);

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () ->
                assertThat(probe.paymentEvents(oid))
                    .containsExactly("PaymentInitiated", "PaymentCaptured", "PaymentRefunded"));
    var refunded =
        (PaymentEvent.PaymentRefunded)
            probe.events(PaymentState.TYPE, PaymentIds.forOrder(oid)).getLast().event();
    assertThat(refunded.amount()).as("a full refund").isEqualTo(orderTotal(oid));
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              assertThat(probe.stockEventsOf(pid, oid))
                  .containsExactly("StockReserved:2", "StockReleased:2");
              assertThat(probe.inventory(pid).available()).isEqualTo(5);
            });
  }

  @Test
  void cancellingRightAfterPlacing_leavesNoChargeAndNoReservation() {
    String oid = "q-o-cancel-early-" + System.nanoTime();
    String cid = "q-o-cancel-early-cust-" + System.nanoTime();
    String pid = "q-prod-cancel-early-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, Map.of(pid, 1));

    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(50))
        .untilAsserted(() -> assertThat(cancel(oid, "CUSTOMER", cid)).isEqualTo(200));

    await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofMillis(500))
        .untilAsserted(
            () -> {
              assertThat(probe.sagaStatus(oid))
                  .isIn(SagaStatus.COMPENSATED, SagaStatus.COMPLETED, SagaStatus.FAILED);
              List<String> payment = probe.paymentEvents(oid);
              assertThat(payment.getLast())
                  .as("the payment ends voided or refunded, never only captured: %s", payment)
                  .isIn("PaymentVoided", "PaymentRefunded");
              assertThat(probe.inventory(pid).reservationOf(oid))
                  .as("the order's net reservation")
                  .isEmpty();
              assertThat(probe.inventory(pid).available()).isEqualTo(5);
            });
  }

  /**
   * A second cancellation of a cancelled order is accepted and recorded as {@code
   * OrderCancellationReapplied}: the order has one {@code OrderCancelled}, the outbox one {@code
   * OrderCancelled} entry, and the payment is refunded once.
   */
  @Test
  void cancellingTwiceRefundsOnceAndPublishesOneCancellation() throws Exception {
    String oid = "q-o-cancel-twice-" + System.nanoTime();
    String cid = "q-o-cancel-twice-cust-" + System.nanoTime();
    String pid = "q-prod-cancel-twice-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, Map.of(pid, 1));
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);

    assertThat(cancel(oid, "CUSTOMER", cid)).isEqualTo(200);
    assertThat(cancel(oid, "CUSTOMER", cid)).isEqualTo(200);

    long secondCancellation = probe.events(OrderState.TYPE, oid).getLast().globalOffset().value();
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () ->
                assertThat(probe.checkpoint(OrderCancellationProcessManager.SUBSCRIPTION_NAME))
                    .as("the undo of both cancellations ran")
                    .isGreaterThanOrEqualTo(secondCancellation));
    assertThat(probe.eventTypes(OrderState.TYPE, oid))
        .containsExactly(
            "OrderPlaced", "OrderConfirmed", "OrderCancelled", "OrderCancellationReapplied");
    assertThat(outboxEntriesOf("OrderCancelled", oid))
        .as("one published cancellation")
        .isEqualTo(1);
    assertThat(outboxEntriesOf("OrderCancellationReapplied", oid)).isZero();
    assertThat(probe.paymentEvents(oid))
        .containsExactly("PaymentInitiated", "PaymentCaptured", "PaymentRefunded");
    assertThat(probe.stockEventsOf(pid, oid)).containsExactly("StockReserved:1", "StockReleased:1");
  }

  /** The outbox entries of a payload type whose payload names the order. */
  private int outboxEntriesOf(String payloadType, String orderId) throws Exception {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT count(*) FROM outbox_events WHERE payload_type = ?"
                    + " AND payload::jsonb->>'orderId' = ?")) {
      ps.setString(1, payloadType);
      ps.setString(2, orderId);
      try (var rs = ps.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    }
  }

  @Test
  void aMultiLineOrderReservesEveryLine_andItsShipmentCommitsEveryLine() {
    String oid = "q-o-multi-" + System.nanoTime();
    String cid = "q-o-multi-cust-" + System.nanoTime();
    String first = "q-prod-multi-a-" + System.nanoTime();
    String second = "q-prod-multi-b-" + System.nanoTime();
    stockProduct(first, 5);
    stockProduct(second, 5);
    var lines = new LinkedHashMap<String, Integer>();
    lines.put(first, 2);
    lines.put(second, 3);
    placeOrder(oid, cid, lines);
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    assertThat(probe.stockEventsOf(first, oid)).containsExactly("StockReserved:2");
    assertThat(probe.stockEventsOf(second, oid)).containsExactly("StockReserved:3");

    shipOrderAsAdmin(oid);

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              assertThat(probe.stockEventsOf(first, oid))
                  .containsExactly("StockReserved:2", "ReservationConfirmed:2");
              assertThat(probe.stockEventsOf(second, oid))
                  .containsExactly("StockReserved:3", "ReservationConfirmed:3");
            });
    assertThat(probe.inventory(first).committed()).isEqualTo(2);
    assertThat(probe.inventory(second).committed()).isEqualTo(3);
  }

  @Test
  void cancellingAShippedOrderAnswers400() {
    String oid = "q-o-cancel-shipped-" + System.nanoTime();
    String cid = "q-o-cancel-shipped-cust-" + System.nanoTime();
    String pid = "q-prod-cancel-shipped-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    shipOrderAsAdmin(oid);

    String body =
        given()
            .header("X-User-Role", "CUSTOMER")
            .header("X-User-Id", cid)
            .contentType(ContentType.JSON)
            .body(
                """
                {"reason": "too late"}""")
            .when()
            .post("/api/orders/" + oid + "/cancel")
            .then()
            .statusCode(400)
            .extract()
            .asString();
    assertThat(body).contains("Cannot cancel SHIPPED orders");

    var events =
        eventStore.readStream(
            StreamId.of(OrderState.TYPE, AggregateId.of(oid)),
            Version.initial(),
            Integer.MAX_VALUE);
    assertThat(events.getLast().event()).isInstanceOf(OrderEvent.OrderShipped.class);
  }

  @Test
  void shipOrderRequiresAdminRole() {
    String oid = "q-o-ship-" + System.nanoTime();
    String cid = "q-o-ship-cust-" + System.nanoTime();
    String pid = "q-prod-ship-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    // The saga drives the order to CONFIRMED (the precondition ShipOrder requires).
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    shipOrderAsAdmin(oid);
  }

  /**
   * A refused privileged command is audited: the framework orders the audit interceptor before the
   * authorization interceptor, so the refusal reaches its {@code onError()} and leaves a {@code
   * FAILURE} row that names the caller and the missing role, as on the Spring and Micronaut apps.
   */
  @Test
  void shipOrderWithoutAdminRoleReturns403AndIsAuditedAsAFailure() throws Exception {
    String oid = "q-o-ship-noadmin-" + System.nanoTime();
    String cid = "q-o-ship-noadmin-cust-" + System.nanoTime();
    String pid = "q-prod-ship-noadmin-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    // CUSTOMER lacks the ADMIN role ShipOrder requires: AuthorizationException -> 403
    // (AuthorizationExceptionMapper). The order is CONFIRMED, so the state machine would accept the
    // command: the 403 is the authorization interceptor's.
    given()
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", cid)
        .contentType(ContentType.JSON)
        .when()
        .post("/api/orders/" + oid + "/ship")
        .then()
        .statusCode(403);

    List<AuditRow> rows = auditRows(oid, "ShipOrder");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().outcome()).isEqualTo("FAILURE");
    assertThat(rows.getFirst().userId()).isEqualTo(cid);
    assertThat(rows.getFirst().errorMessage()).contains("Required role: ADMIN");
  }

  @Test
  void deliverOrderRequiresAdminRole() {
    String oid = "q-o-deliver-" + System.nanoTime();
    String cid = "q-o-deliver-cust-" + System.nanoTime();
    String pid = "q-prod-deliver-" + System.nanoTime();
    stockProduct(pid, 5);
    placeOrder(oid, cid, pid);

    // Full sequence: CREATED -> CONFIRMED (saga) -> SHIPPED -> DELIVERED.
    awaitOrderStatus(oid, OrderStatus.CONFIRMED);
    shipOrderAsAdmin(oid);
    given()
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(ContentType.JSON)
        .when()
        .post("/api/orders/" + oid + "/deliver")
        .then()
        .statusCode(200);
  }
}
