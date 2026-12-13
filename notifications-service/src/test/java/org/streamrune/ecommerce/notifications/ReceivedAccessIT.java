package org.streamrune.ecommerce.notifications;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import java.net.URL;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/**
 * Who reads what the notifications service received, over real HTTP. {@code GET /received} shows
 * the body of every integration event, and a body names an order and may hold a customer's cancel
 * reason: it answers an {@code ADMIN}, the role together with an identity, and nobody else. {@code
 * GET /health} says that the service runs, to everyone, and says nothing more.
 */
@QuarkusTest
@QuarkusTestResource(NotificationsTestResources.class)
class ReceivedAccessIT {

  @TestHTTPResource("/")
  URL base;

  @Test
  void whatWasReceivedIsReadByAnAdminAndByNobodyElse() throws Exception {
    ServiceHttp service = new ServiceHttp(base);
    try (Broker broker = new Broker()) {
      broker.publish(
          "entry-access-1",
          "OrderCancelled",
          "{\"orderId\": \"order-access-1\", \"reason\": \"changed my mind\"}");
    }
    await().atMost(10, SECONDS).until(() -> !service.received("entry-access-1").isEmpty());

    String[][] refused = {
      {null, null},
      {null, "ADMIN"},
      {"admin-1", null},
      {"   ", "ADMIN"},
      {"cust-alice", "CUSTOMER"},
      {"admin-1", "admin"},
      {"admin-1", "ADMINISTRATOR"}
    };
    for (String[] caller : refused) {
      HttpResponse<String> answer = service.get("received", caller[0], caller[1]);
      assertThat(answer.statusCode())
          .as("GET /received as id=%s role=%s", caller[0], caller[1])
          .isEqualTo(403);
      assertThat(answer.body())
          .as("the refusal sent to id=%s role=%s", caller[0], caller[1])
          .doesNotContain("order-access-1", "changed my mind", "entry-access-1");
    }

    HttpResponse<String> admin = service.get("received", "admin-1", "ADMIN");
    assertThat(admin.statusCode()).isEqualTo(200);
    assertThat(admin.body()).contains("order-access-1", "changed my mind", "entry-access-1");
  }

  @Test
  void theHealthEndpointAnswersEveryoneAndCarriesNoBody() throws Exception {
    ServiceHttp service = new ServiceHttp(base);

    HttpResponse<String> anonymous = service.get("health", null, null);
    assertThat(anonymous.statusCode()).isEqualTo(200);
    assertThat(anonymous.body()).isEmpty();

    HttpResponse<String> admin = service.get("health", "admin-1", "ADMIN");
    assertThat(admin.statusCode()).isEqualTo(200);
    assertThat(admin.body()).isEmpty();
  }
}
