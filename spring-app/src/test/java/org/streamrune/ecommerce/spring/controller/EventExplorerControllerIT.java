package org.streamrune.ecommerce.spring.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.FluxExchangeResult;
import org.streamrune.ecommerce.spring.AbstractIntegrationTest;

class EventExplorerControllerIT extends AbstractIntegrationTest {

  private String createProduct(String id) {
    String body =
        """
        {
          "productId": "%s",
          "name": "Event Explorer Widget",
          "description": "event test",
          "category": "Test",
          "price": 5.00
        }"""
            .formatted(id);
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
    return id;
  }

  @Test
  void listEventsReturnsNonNullList() {
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> events =
        client
            .get()
            .uri("/api/events")
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();

    assertThat(events).isNotNull();
  }

  @Test
  void listEventsWithOffsetAndLimitReturnsOk() {
    client
        .get()
        .uri("/api/events?offset=0&limit=5")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isOk();
  }

  @Test
  void listEventsContainsExpectedFieldsAfterProductCreation() {
    String pid = "evt-prod-" + System.nanoTime();
    createProduct(pid);
    // The page of the global stream starts just before the product's event: the shared test
    // database holds the events of every other test class, more than one page of them.
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> productStream =
        client
            .get()
            .uri("/api/events/product/" + pid)
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();
    assertThat(productStream).isNotEmpty();
    long before = ((Number) productStream.getFirst().get("globalOffset")).longValue() - 1;

    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              @SuppressWarnings("unchecked")
              List<Map<String, Object>> events =
                  client
                      .get()
                      .uri("/api/events?offset=" + before + "&limit=200")
                      .header("X-User-Id", "admin-1")
                      .header("X-User-Role", "ADMIN")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody(List.class)
                      .returnResult()
                      .getResponseBody();

              assertThat(events).isNotNull();
              // each event should have the expected keys
              if (!events.isEmpty()) {
                Map<String, Object> first = events.getFirst();
                assertThat(first)
                    .containsKeys("globalOffset", "streamId", "eventType", "timestamp");
              }

              // at least one event for the product stream should be present
              boolean hasProductEvent =
                  events.stream()
                      .anyMatch(
                          e -> {
                            String streamId = (String) e.get("streamId");
                            return streamId != null && streamId.contains(pid);
                          });
              assertThat(hasProductEvent).isTrue();
            });
  }

  @Test
  void streamEventsByStreamIdReturnsEventsForProduct() {
    String pid = "evt-stream-" + System.nanoTime();
    createProduct(pid);

    // The command bus id extractor for ProductCommand returns the productId directly, so the
    // stream is the product type plus the productId value.
    await()
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () -> {
              @SuppressWarnings("unchecked")
              List<Map<String, Object>> events =
                  client
                      .get()
                      .uri("/api/events/product/" + pid)
                      .header("X-User-Id", "admin-1")
                      .header("X-User-Role", "ADMIN")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody(List.class)
                      .returnResult()
                      .getResponseBody();

              assertThat(events).isNotNull();
              assertThat(events).isNotEmpty();
              // all events should belong to this stream
              events.forEach(
                  e -> assertThat((String) e.get("streamId")).isEqualTo("product:" + pid));
            });
  }

  @Test
  void aStreamLongerThanTheSnapshotIntervalAnswersItsWholeHistory() {
    String pid = "evt-long-" + System.nanoTime();
    int shipments = 8;
    createProduct(pid);
    for (int quantity = 1; quantity <= shipments; quantity++) {
      client
          .post()
          .uri("/api/inventory/" + pid + "/receive")
          .header("X-User-Id", "admin-1")
          .header("X-User-Role", "ADMIN")
          .contentType(MediaType.APPLICATION_JSON)
          .bodyValue("{\"quantity\": " + quantity + "}")
          .exchange()
          .expectStatus()
          .is2xxSuccessful();
    }

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> events =
        client
            .get()
            .uri("/api/events/inventory/" + pid)
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();

    // The bus snapshots every fifth event, so a load would start after the fifth.
    assertThat(events).hasSize(shipments);
    assertThat(events)
        .extracting(e -> ((Number) ((Map<?, ?>) e.get("payload")).get("quantity")).intValue())
        .containsExactly(1, 2, 3, 4, 5, 6, 7, 8);
  }

  @Test
  void streamEventsByNonExistentStreamIdReturnsEmptyList() {
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> events =
        client
            .get()
            .uri("/api/events/product/nonexistent-stream-" + System.nanoTime())
            .header("X-User-Id", "admin-1")
            .header("X-User-Role", "ADMIN")
            .exchange()
            .expectStatus()
            .isOk()
            .expectBody(List.class)
            .returnResult()
            .getResponseBody();

    assertThat(events).isNotNull();
    assertThat(events).isEmpty();
  }

  @Test
  void aNonConformingType_isA400() {
    client
        .get()
        .uri("/api/events/Order/x")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isBadRequest();
    client
        .get()
        .uri("/api/events/order-line/x")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isBadRequest();
  }

  @Test
  void aSingleSegmentOtherThanSse_matchesNoRoute() {
    client
        .get()
        .uri("/api/events/o-1")
        .header("X-User-Id", "admin-1")
        .header("X-User-Role", "ADMIN")
        .exchange()
        .expectStatus()
        .isNotFound();
  }

  @Test
  void sseEndpointReturnsTextEventStreamContentType() {
    // The feed never ends on its own: the status and the content type come with the head of the
    // response, and the body is then cancelled, which closes the connection.
    FluxExchangeResult<String> feed =
        client
            .get()
            .uri("/api/events/sse")
            .accept(MediaType.TEXT_EVENT_STREAM)
            .exchange()
            .expectStatus()
            .isOk()
            .expectHeader()
            .contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
            .returnResult(String.class);
    feed.getResponseBody().subscribe().dispose();
  }
}
