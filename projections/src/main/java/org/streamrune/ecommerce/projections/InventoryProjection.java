package org.streamrune.ecommerce.projections;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelRows;
import org.streamrune.ecommerce.domain.inventory.InventoryEvent;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.ecommerce.queries.dto.InventoryView;

/**
 * The operators' inventory view: one row per product of the catalogue, with the units available,
 * reserved and committed. The row is opened, with nothing held, when the product is created, so a
 * product without stock is listed too; the inventory's events move its counts. Like {@code
 * ProductProjection}, it changes only a row whose product it has seen created: the inventory
 * endpoints refuse a product the catalogue does not hold, so its {@code ProductCreated} comes first
 * in the global stream. A refused reservation changes no count.
 *
 * <p>An order changes the row of each of its products when it reserves the units and again when it
 * ships or is cancelled, and a popular product collects such events from many orders. So the
 * projection loads the rows of a batch once, applies the events to them in memory and writes each
 * changed row once.
 */
public class InventoryProjection extends BaseProjection {

  public InventoryProjection(ProjectionRepository repository) {
    super(repository, "inventory");
  }

  @Override
  public void process(List<EventEnvelope> events) {
    ReadModelRows<InventoryView> rows = loadRows(changedProducts(events), InventoryView.class);
    for (var envelope : events) {
      switch (envelope.event()) {
        case ProductEvent.ProductCreated e ->
            rows.put(e.productId(), new InventoryView(e.productId(), e.name(), 0, 0, 0));
        case InventoryEvent.StockReserved e ->
            update(
                rows,
                e.productId(),
                v ->
                    new InventoryView(
                        v.productId(),
                        v.productName(),
                        e.availableAfter(),
                        v.reserved() + e.quantity(),
                        v.committed()));
        case InventoryEvent.StockReleased e ->
            update(
                rows,
                e.productId(),
                v ->
                    new InventoryView(
                        v.productId(),
                        v.productName(),
                        e.availableAfter(),
                        v.reserved() - e.quantity(),
                        v.committed()));
        case InventoryEvent.ReservationConfirmed e ->
            update(
                rows,
                e.productId(),
                v ->
                    new InventoryView(
                        v.productId(),
                        v.productName(),
                        v.available(),
                        v.reserved() - e.quantity(),
                        v.committed() + e.quantity()));
        case InventoryEvent.ShipmentReceived e ->
            update(
                rows,
                e.productId(),
                v ->
                    new InventoryView(
                        v.productId(),
                        v.productName(),
                        e.availableAfter(),
                        v.reserved(),
                        v.committed()));
        case InventoryEvent.InventoryAdjusted e ->
            update(
                rows,
                e.productId(),
                v ->
                    new InventoryView(
                        v.productId(),
                        v.productName(),
                        e.availableAfter(),
                        v.reserved(),
                        v.committed()));
        default -> {}
      }
    }
    writeRows(rows);
  }

  /** The products whose inventory the batch changes: the rows it needs. */
  private static Set<String> changedProducts(List<EventEnvelope> events) {
    var ids = new LinkedHashSet<String>();
    for (var envelope : events) {
      if (envelope.event() instanceof InventoryEvent e) {
        ids.add(e.productId());
      }
    }
    return ids;
  }

  /** Changes the row of a product the projection has seen created. */
  private static void update(
      ReadModelRows<InventoryView> rows, String productId, UnaryOperator<InventoryView> change) {
    rows.get(productId).ifPresent(v -> rows.put(productId, change.apply(v)));
  }

  public InventoryView get(String productId) {
    return findById(productId, InventoryView.class).orElse(null);
  }

  public List<InventoryView> listAll() {
    return repository.findAll(projectionName(), InventoryView.class);
  }
}
