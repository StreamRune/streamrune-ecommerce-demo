package org.streamrune.ecommerce.domain.order;

import java.util.List;
import org.streamrune.core.DomainEvent;
import org.streamrune.ecommerce.domain.common.Money;

public sealed interface OrderEvent extends DomainEvent {
  record OrderPlaced(String orderId, String customerId, List<OrderLine> lines, Money total)
      implements OrderEvent {}

  record OrderConfirmed(String orderId) implements OrderEvent {}

  /** {@code lines} are the order's lines: the shipment commits the stock reserved for each. */
  record OrderShipped(String orderId, List<OrderLine> lines) implements OrderEvent {
    public OrderShipped {
      lines = lines == null ? List.of() : List.copyOf(lines);
    }
  }

  record OrderDelivered(String orderId) implements OrderEvent {}

  /**
   * The order is cancelled: the business fact, once per order. {@code lines} are the order's lines,
   * empty for an id nobody placed: the undo of a cancellation acts on the stock reserved for each
   * line.
   */
  record OrderCancelled(String orderId, String reason, List<OrderLine> lines)
      implements OrderEvent {
    public OrderCancelled {
      lines = lines == null ? List.of() : List.copyOf(lines);
    }
  }

  /**
   * A cancellation of an order that is already cancelled. It changes nothing about the order: the
   * order stays cancelled, with the reason of its {@link OrderCancelled}, and the event is neither
   * published nor shown. It runs the undo of the order's money and stock once more, as {@link
   * OrderCancelled} does: a reservation stored after the earlier undo ran (the fulfillment saga's
   * {@code ReserveStock} in flight while the order was cancelled) is released by this one. {@code
   * lines} are the order's lines.
   */
  record OrderCancellationReapplied(String orderId, String reason, List<OrderLine> lines)
      implements OrderEvent {
    public OrderCancellationReapplied {
      lines = lines == null ? List.of() : List.copyOf(lines);
    }
  }

  record OrderLine(String productId, int quantity, Money unitPrice) {}
}
