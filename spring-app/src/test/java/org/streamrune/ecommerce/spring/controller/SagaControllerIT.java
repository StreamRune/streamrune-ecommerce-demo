package org.streamrune.ecommerce.spring.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.streamrune.ecommerce.spring.AbstractIntegrationTest;

class SagaControllerIT extends AbstractIntegrationTest {

  /** Creates the product in the catalogue and receives its opening stock into the inventory. */
  private void stockProduct(String pid, int quantity) {
    String body =
        """
        {
          "productId": "%s",
          "name": "Saga Widget",
          "description": "saga test product",
          "category": "Test",
          "price": 15.00
        }"""
            .formatted(pid);
    client
        .post()
        .uri("/api/products")
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
    client
        .post()
        .uri("/api/inventory/" + pid + "/receive")
        .header("X-User-Role", "ADMIN")
        .header("X-User-Id", "test-admin")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"quantity\": %d}".formatted(quantity))
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
  }

  private void registerCustomer(String cid) {
    String body =
        """
        {
          "customerId": "%s",
          "name": "Saga Customer",
          "email": "saga-%s@example.com",
          "address": "1 Saga Lane",
          "phone": "555-0200"
        }"""
            .formatted(cid, System.nanoTime());
    client
        .post()
        .uri("/api/customers")
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", cid)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
  }

  private void placeOrder(String oid, String cid, String pid) {
    String body =
        """
        {
          "orderId": "%s",
          "customerId": "%s",
          "lines": [
            {"productId": "%s", "quantity": 1}
          ]
        }"""
            .formatted(oid, cid, pid);
    client
        .post()
        .uri("/api/orders")
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", cid)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body)
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
  }

  @Test
  void listSagasReturnsNonNullList() {
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> sagas =
        client
            .get()
            .uri("/api/saga/fulfillments")
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();

    assertThat(sagas).isNotNull();
  }

  @Test
  void listSagasWithLimitQueryParamReturnsOk() {
    client
        .get()
        .uri("/api/saga/fulfillments?limit=5")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isOk();
  }

  @Test
  void getSagaForUnknownIdReturns404() {
    client
        .get()
        .uri("/api/saga/fulfillments/nonexistent-saga-" + System.nanoTime())
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isNotFound();
  }

  /**
   * An order of a product with stock in its inventory runs the whole fulfillment: the saga ends
   * {@code COMPLETED} and the order {@code CONFIRMED}, not merely a saga that exists.
   */
  @Test
  void placingAnOrderOfAStockedProductCompletesItsSagaAndConfirmsTheOrder() {
    String cid = "saga-cust-" + System.nanoTime();
    String pid = "saga-prod-" + System.nanoTime();
    String oid = "saga-order-" + System.nanoTime();

    registerCustomer(cid);
    stockProduct(pid, 50);

    // Wait for projections to catch up before placing the order
    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () ->
                client
                    .get()
                    .uri("/api/products/" + pid)
                    .header("X-User-Role", "ADMIN")
                    .header("X-User-Id", "test-admin")
                    .exchange()
                    .expectStatus()
                    .isOk());

    placeOrder(oid, cid, pid);

    // A saga should eventually be created and appear in the list
    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              @SuppressWarnings("unchecked")
              List<Map<String, Object>> sagas =
                  client
                      .get()
                      .uri("/api/saga/fulfillments?limit=100")
                      .header("X-User-Id", "admin-1")
                      .header("X-User-Role", "ADMIN")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody(List.class)
                      .returnResult()
                      .getResponseBody();

              assertThat(sagas).isNotNull();
              boolean hasSagaForOrder =
                  sagas.stream()
                      .anyMatch(
                          s -> {
                            String sagaType = (String) s.get("sagaType");
                            String state = (String) s.get("state");
                            return sagaType != null
                                && sagaType.equals("order-fulfillment")
                                && state != null
                                && state.contains(oid);
                          });
              assertThat(hasSagaForOrder)
                  .as("Expected a fulfillment saga entry for order %s", oid)
                  .isTrue();
            });

    await()
        .atMost(Duration.ofSeconds(20))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              @SuppressWarnings("unchecked")
              Map<String, Object> saga =
                  client
                      .get()
                      .uri("/api/saga/fulfillments/fulfillment-" + oid)
                      .header("X-User-Id", "admin-1")
                      .header("X-User-Role", "ADMIN")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody(Map.class)
                      .returnResult()
                      .getResponseBody();
              assertThat(saga).isNotNull();
              assertThat(saga.get("fulfillmentStatus")).isEqualTo("COMPLETED");
              @SuppressWarnings("unchecked")
              Map<String, Object> order =
                  client
                      .get()
                      .uri("/api/orders/" + oid)
                      .header("X-User-Id", "admin-1")
                      .header("X-User-Role", "ADMIN")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody(Map.class)
                      .returnResult()
                      .getResponseBody();
              assertThat(order).isNotNull();
              assertThat(order.get("status")).isEqualTo("CONFIRMED");
            });
  }

  /** The flag both payment-failure routes flip, read through the admin listing. */
  private boolean failureInjected() {
    @SuppressWarnings("unchecked")
    Map<String, Object> state =
        client
            .get()
            .uri("/api/admin/payment-failure")
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(Map.class)
            .returnResult()
            .getResponseBody();
    assertThat(state).isNotNull();
    return (Boolean) state.get("failureInjected");
  }

  @Test
  void injectFailureWithAdminRoleTogglesPaymentFailureState() {
    // The route flips the shared PaymentGatewaySimulator flag regardless of the saga id, so a
    // dummy id is enough; it is the admin toggle's shorthand and needs the ADMIN role like it.
    boolean initial = failureInjected();

    @SuppressWarnings("unchecked")
    Map<String, Object> result =
        client
            .post()
            .uri("/api/saga/fulfillments/any-saga-id/inject-failure")
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(Map.class)
            .returnResult()
            .getResponseBody();

    assertThat(result).isNotNull();
    assertThat(result.get("failureInjected")).isEqualTo(!initial);
    assertThat(failureInjected()).isEqualTo(!initial);

    // restore
    client
        .post()
        .uri("/api/saga/fulfillments/any-saga-id/inject-failure")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isOk();
    assertThat(failureInjected()).isEqualTo(initial);
  }

  @Test
  void injectFailureWithoutAdminRoleIsForbiddenAndLeavesTheFlag() {
    boolean initial = failureInjected();

    client
        .post()
        .uri("/api/saga/fulfillments/any-saga-id/inject-failure")
        .exchange()
        .expectStatus()
        .isForbidden();
    assertThat(failureInjected()).isEqualTo(initial);

    client
        .post()
        .uri("/api/saga/fulfillments/any-saga-id/inject-failure")
        .header("X-User-Role", "CUSTOMER")
        .exchange()
        .expectStatus()
        .isForbidden();
    assertThat(failureInjected()).isEqualTo(initial);
  }

  /**
   * A saga's state names the order, the customer, the payment and the total of one purchase: an
   * ADMIN reads every saga, a customer the sagas of their own orders ({@code
   * OwnerOrAdminRestAccessIT} has the table of callers). A request without an identity is refused
   * on both reads, and a customer is refused the saga of an order that is not theirs.
   */
  @Test
  void theSagaReadsAreForAnAdminOrTheCustomerOfTheOrder() {
    for (String path :
        new String[] {"/api/saga/fulfillments", "/api/saga/fulfillments/fulfillment-any"}) {
      client.get().uri(path).exchange().expectStatus().isForbidden();
      client.get().uri(path).header("X-User-Role", "ADMIN").exchange().expectStatus().isForbidden();
    }
    client
        .get()
        .uri("/api/saga/fulfillments")
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", "cust-alice")
        .exchange()
        .expectStatus()
        .isOk();
    client
        .get()
        .uri("/api/saga/fulfillments/fulfillment-any")
        .header("X-User-Role", "CUSTOMER")
        .header("X-User-Id", "cust-alice")
        .exchange()
        .expectStatus()
        .isForbidden();
    client
        .get()
        .uri("/api/saga/fulfillments")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isOk();
    client
        .get()
        .uri("/api/saga/fulfillments/fulfillment-any")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isNotFound();
  }
}
