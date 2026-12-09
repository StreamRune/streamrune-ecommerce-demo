package org.streamrune.ecommerce.micronaut.config;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.types.EventType;
import org.streamrune.ecommerce.domain.customer.CustomerEvent;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.domain.inventory.InventoryEvent;
import org.streamrune.ecommerce.domain.inventory.InventoryState;
import org.streamrune.ecommerce.domain.order.OrderEvent;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.payment.PaymentEvent;
import org.streamrune.ecommerce.domain.payment.PaymentState;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.ecommerce.domain.product.ProductState;

/**
 * Pins the name every event and aggregate state is stored under. The names are part of the data:
 * rows already in {@code event_stream} and {@code snapshot_store} carry them, so a registration
 * that named a class differently would leave those rows unreadable.
 */
class StoredEventNamesTest {

  private final EventTypeRegistry registry = new StreamRuneFactory().eventTypeRegistry();

  @Test
  void every_event_keeps_its_stored_name() {
    assertEquals(
        new EventType("ProductCreated"), registry.eventTypeOf(ProductEvent.ProductCreated.class));
    assertEquals(
        new EventType("PriceUpdated"), registry.eventTypeOf(ProductEvent.PriceUpdated.class));
    assertEquals(
        new EventType("ProductDiscontinued"),
        registry.eventTypeOf(ProductEvent.ProductDiscontinued.class));
    assertEquals(new EventType("OrderPlaced"), registry.eventTypeOf(OrderEvent.OrderPlaced.class));
    assertEquals(
        new EventType("OrderConfirmed"), registry.eventTypeOf(OrderEvent.OrderConfirmed.class));
    assertEquals(
        new EventType("OrderShipped"), registry.eventTypeOf(OrderEvent.OrderShipped.class));
    assertEquals(
        new EventType("OrderDelivered"), registry.eventTypeOf(OrderEvent.OrderDelivered.class));
    assertEquals(
        new EventType("OrderCancelled"), registry.eventTypeOf(OrderEvent.OrderCancelled.class));
    assertEquals(
        new EventType("CustomerRegistered"),
        registry.eventTypeOf(CustomerEvent.CustomerRegistered.class));
    assertEquals(
        new EventType("ProfileUpdated"), registry.eventTypeOf(CustomerEvent.ProfileUpdated.class));
    assertEquals(
        new EventType("DataExportRequested"),
        registry.eventTypeOf(CustomerEvent.DataExportRequested.class));
    assertEquals(
        new EventType("CustomerForgotten"),
        registry.eventTypeOf(CustomerEvent.CustomerForgotten.class));
    assertEquals(
        new EventType("PaymentInitiated"),
        registry.eventTypeOf(PaymentEvent.PaymentInitiated.class));
    assertEquals(
        new EventType("PaymentCaptured"), registry.eventTypeOf(PaymentEvent.PaymentCaptured.class));
    assertEquals(
        new EventType("PaymentRefunded"), registry.eventTypeOf(PaymentEvent.PaymentRefunded.class));
    assertEquals(
        new EventType("PaymentFailed"), registry.eventTypeOf(PaymentEvent.PaymentFailed.class));
    assertEquals(
        new EventType("PaymentVoided"), registry.eventTypeOf(PaymentEvent.PaymentVoided.class));
    assertEquals(
        new EventType("StockReserved"), registry.eventTypeOf(InventoryEvent.StockReserved.class));
    assertEquals(
        new EventType("StockReservationRefused"),
        registry.eventTypeOf(InventoryEvent.StockReservationRefused.class));
    assertEquals(
        new EventType("StockReleased"), registry.eventTypeOf(InventoryEvent.StockReleased.class));
    assertEquals(
        new EventType("ReservationConfirmed"),
        registry.eventTypeOf(InventoryEvent.ReservationConfirmed.class));
    assertEquals(
        new EventType("ShipmentReceived"),
        registry.eventTypeOf(InventoryEvent.ShipmentReceived.class));
    assertEquals(
        new EventType("InventoryAdjusted"),
        registry.eventTypeOf(InventoryEvent.InventoryAdjusted.class));
  }

  @Test
  void every_aggregate_state_keeps_its_stored_name() {
    assertEquals("ProductState", registry.stateTypeOf(ProductState.class));
    assertEquals("OrderState", registry.stateTypeOf(OrderState.class));
    assertEquals("CustomerState", registry.stateTypeOf(CustomerState.class));
    assertEquals("PaymentState", registry.stateTypeOf(PaymentState.class));
    assertEquals("InventoryState", registry.stateTypeOf(InventoryState.class));
  }
}
