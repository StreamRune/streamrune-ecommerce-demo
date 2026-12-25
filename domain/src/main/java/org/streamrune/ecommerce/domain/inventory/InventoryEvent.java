package org.streamrune.ecommerce.domain.inventory;

import org.streamrune.core.DomainEvent;

public sealed interface InventoryEvent extends DomainEvent {

  /** The product whose stock the event is about. */
  String productId();

  record StockReserved(String productId, String orderId, int quantity, int availableAfter)
      implements InventoryEvent {}

  /**
   * The order asked for more units than the product holds available. Nothing is reserved; the
   * fulfillment saga cancels the order with the reason this event gives.
   */
  record StockReservationRefused(String productId, String orderId, int requested, int available)
      implements InventoryEvent {}

  record StockReleased(String productId, String orderId, int quantity, int availableAfter)
      implements InventoryEvent {}

  record ReservationConfirmed(String productId, String orderId, int quantity)
      implements InventoryEvent {}

  record ShipmentReceived(String productId, int quantity, int availableAfter)
      implements InventoryEvent {}

  record InventoryAdjusted(String productId, int quantityChange, String reason, int availableAfter)
      implements InventoryEvent {}
}
