package org.streamrune.ecommerce.projections;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.inventory.InventoryEvent;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.ecommerce.queries.dto.InventoryView;
import org.streamrune.test.InMemoryProjectionRepository;

/**
 * The operators' inventory view: a row per product of the catalogue, opened empty when the product
 * is created, whose counts follow the inventory events.
 */
class InventoryProjectionTest {

  /** The names of the repository methods the projection called, in order. */
  private final List<String> calls = new ArrayList<>();

  private final InventoryProjection projection =
      new InventoryProjection(recording(new InMemoryProjectionRepository()));
  private final ProjectionEvents events = new ProjectionEvents();

  @Test
  void aCreatedProductIsListedWithNothingHeld() {
    process(created("p-1", "Widget"));

    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 0, 0, 0));
    assertThat(projection.listAll()).hasSize(1);
  }

  @Test
  void theCountsFollowTheInventoryEvents() {
    process(created("p-1", "Widget"), new InventoryEvent.ShipmentReceived("p-1", 20, 20));
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 20, 0, 0));

    process(new InventoryEvent.StockReserved("p-1", "o-1", 3, 17));
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 17, 3, 0));

    process(new InventoryEvent.ReservationConfirmed("p-1", "o-1", 3));
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 17, 0, 3));

    process(
        new InventoryEvent.StockReserved("p-1", "o-2", 2, 15),
        new InventoryEvent.StockReleased("p-1", "o-2", 2, 17));
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 17, 0, 3));

    process(new InventoryEvent.InventoryAdjusted("p-1", -7, "Stocktake", 10));
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 10, 0, 3));
  }

  /** Eight events of two products: one read of both rows and one write of both. */
  @Test
  void aBatchReadsAndWritesItsRowsOnce() {
    process(created("p-1", "Widget"), created("p-2", "Gadget"));
    calls.clear();

    process(
        new InventoryEvent.ShipmentReceived("p-1", 20, 20),
        new InventoryEvent.ShipmentReceived("p-2", 5, 5),
        new InventoryEvent.StockReserved("p-1", "o-1", 3, 17),
        new InventoryEvent.StockReserved("p-1", "o-2", 2, 15),
        new InventoryEvent.StockReserved("p-2", "o-2", 1, 4),
        new InventoryEvent.ReservationConfirmed("p-1", "o-1", 3),
        new InventoryEvent.StockReleased("p-1", "o-2", 2, 17),
        new InventoryEvent.StockReleased("p-2", "o-2", 1, 5));

    assertThat(calls)
        .containsOnlyOnce("findAllById", "saveAll")
        .doesNotContain("findById", "save", "delete");
    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 17, 0, 3));
    assertThat(projection.get("p-2")).isEqualTo(new InventoryView("p-2", "Gadget", 5, 0, 0));
  }

  private static ProductEvent.ProductCreated created(String productId, String name) {
    return new ProductEvent.ProductCreated(
        productId, name, null, "Gadgets", new Money(BigDecimal.TEN, "USD"));
  }

  /** {@code repository}, with the name of every method called on it added to {@link #calls}. */
  private ProjectionRepository recording(ProjectionRepository repository) {
    return (ProjectionRepository)
        Proxy.newProxyInstance(
            InventoryProjectionTest.class.getClassLoader(),
            new Class<?>[] {ProjectionRepository.class},
            (proxy, method, arguments) -> {
              calls.add(method.getName());
              return method.invoke(repository, arguments);
            });
  }

  private void process(DomainEvent... list) {
    projection.process(events.of(list));
  }

  @Test
  void aRefusedReservationChangesNoCount() {
    process(
        created("p-1", "Widget"),
        new InventoryEvent.ShipmentReceived("p-1", 2, 2),
        new InventoryEvent.StockReservationRefused("p-1", "o-1", 3, 2));

    assertThat(projection.get("p-1")).isEqualTo(new InventoryView("p-1", "Widget", 2, 0, 0));
  }

  @Test
  void anInventoryEventOfAProductNeverCreatedChangesNothing() {
    process(new InventoryEvent.ShipmentReceived("p-none", 5, 5));

    assertThat(projection.get("p-none")).isNull();
    assertThat(projection.listAll()).isEmpty();
  }
}
