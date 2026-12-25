# Chapter 8 — Order Aggregate & Snapshots

> **What you'll learn:**
> - How to model an aggregate that moves through a strict lifecycle with a state machine
> - How to enforce lifecycle rules in `decide` so invalid transitions are rejected at the domain boundary
> - What snapshots are, why they exist, and when the overhead is worth paying
> - How to configure `SnapshotPolicy.everyNEvents(N)` on the `VirtualThreadCommandBus`
> - How to wire and test the `OrderDecider` and verify that snapshots are stored after enough events

---

## What We're Building and Why

Every e-commerce system has an `Order`. An order is not just a bag of data — it has a **lifecycle**. It starts as `CREATED` when a customer places it. It becomes `CONFIRMED` once its payment is captured and its stock reserved, which the fulfillment saga of chapter 11 checks and records. It becomes `SHIPPED` when it leaves the warehouse. It becomes `DELIVERED` when a courier hands it over. Until it ships it can be `CANCELLED`.

Each state transition is one-way. An order cannot move backwards from `CONFIRMED` to `CREATED`. An order cannot be shipped before it is confirmed. A shipped or delivered order cannot be cancelled: it is on its way. A cancelled order, on the other hand, accepts another cancellation: every cancellation starts the undo of the order's money and stock (chapter 11), and a reservation stored after an earlier undo ran is released by the next one. The order is cancelled once, though: the first cancellation records `OrderCancelled`, the business fact the read model shows and chapter 13 publishes, and a later one records `OrderCancellationReapplied`, which changes nothing about the order and only runs the undo again. These rules are not UI-level validations — they are domain invariants that must be enforced regardless of how a command arrives. The `decide` function is the right place to enforce them.

### The Snapshot Problem

Every time the `CommandBus` processes a command for an existing aggregate, it must reconstruct the current state. It does this by reading the entire event stream from the event store and calling `evolve` once per event.

For most aggregates this is fast: `Product` typically has a handful of events — a `ProductCreated`, a few `PriceUpdated`, maybe a `ProductDiscontinued`. The replay cost is negligible.

Orders are different. A busy order might accumulate dozens of events as it moves through fulfilment, receives partial shipment updates, gets a hold placed on it, and finally delivers. In a high-throughput system, replaying fifty events for every command becomes measurably slow.

**Snapshots** solve this. After a configurable number of events, StreamRune serialises the current `AggregateState` to the event store as a snapshot record. On the next command, the `CommandBus` loads the most recent snapshot as the starting state and replays only the events that arrived *after* the snapshot was taken. If the snapshot is recent, the replay window is small.

The domain logic changes nothing. The `Decider` continues to receive a fully-reconstructed `OrderState` — it does not know whether that state came from a full replay or a snapshot-plus-tail replay. Snapshots are purely an infrastructure optimisation.

You activate them with a single call in the `CommandBus` builder:

```java
.snapshotPolicy(SnapshotPolicy.everyNEvents(5))
```

That is the only line you need to write. The rest of this chapter focuses on building the aggregate that benefits from it.

The threshold counts events **per aggregate stream**, not across the whole system. With `everyNEvents(5)`, a snapshot is written once an individual order accumulates five events since its last snapshot. The happy-path lifecycle is only four events (placed, confirmed, shipped, delivered), so a plain happy-path order never reaches the threshold; you need at least one extra event — for example a second cancellation of a cancelled order, which the order accepts and records as `OrderCancellationReapplied`. Orders that stop well below the threshold never get a snapshot, and that is fine: the saving only matters for streams that grow long.

---

## Domain Model

### OrderStatus

The lifecycle is expressed as a plain enum. There are no methods on the enum — the state machine logic lives in `decide`.

Create `domain/src/main/java/org/streamrune/ecommerce/domain/order/OrderStatus.java`:

```java
package org.streamrune.ecommerce.domain.order;

public enum OrderStatus {
  CREATED,
  CONFIRMED,
  SHIPPED,
  DELIVERED,
  CANCELLED
}
```

The five values map directly to the five transitions in the lifecycle. Having them in an enum lets you use `switch` exhaustively in both `decide` and `evolve`, and the compiler will warn if you add a status without handling it.

### OrderCommand

Create `domain/src/main/java/org/streamrune/ecommerce/domain/order/OrderCommand.java`:

```java
package org.streamrune.ecommerce.domain.order;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.streamrune.core.Command;
import org.streamrune.core.types.IdConstraints;
import org.streamrune.ecommerce.domain.common.Money;

public sealed interface OrderCommand extends Command {
  /**
   * Places an order. The constructor checks the order id's length, so every app that builds a
   * {@code PlaceOrder} applies the same rule: a client-supplied order id must also become a valid
   * saga id. The order stream takes any id {@code AggregateId.of} accepts, up to 255 characters,
   * but the fulfillment saga that {@code OrderPlaced} starts is identified by {@code "fulfillment-"
   * + orderId}, and a {@code SagaId} holds 255 characters at most. Refused only there, the order
   * would already be placed and the saga could never start: its first event would be quarantined as
   * poison and the order would stay {@code CREATED} for good. Refused here, the order endpoint
   * answers {@code 400} and nothing is written. The message never echoes the id.
   *
   * <p>A blank order id or one with a control character is refused where the command bus builds the
   * stream id with {@code AggregateId.of}, before anything is written, so the constructor adds only
   * the length rule. The payment id {@code "pay-" + orderId} is shorter by eight characters than
   * the saga id and fits whenever that does.
   *
   * <p>The customer id is at most 255 characters, the longest id a registered customer can have.
   * The order read model indexes it (the customer's order list), and a database index entry holds a
   * bounded number of bytes: a longer customer id would be stored in {@code OrderPlaced} and then
   * fail every save of the order's row, which halts the order projection. Refused here, nothing is
   * written. The message never echoes the id.
   *
   * <p>The lines are not empty and name each product once: stock is reserved per order and product,
   * so two lines of one product would be reserved once. The message never echoes a product id.
   */
  record PlaceOrder(String orderId, String customerId, List<OrderLine> lines)
      implements OrderCommand {

    /** The prefix of the saga id the order starts: {@code "fulfillment-" + orderId}. */
    public static final String SAGA_ID_PREFIX = "fulfillment-";

    /** The longest order id whose saga id {@code "fulfillment-" + orderId} fits 255 characters. */
    public static final int MAX_ORDER_ID_LENGTH =
        IdConstraints.MAX_LENGTH - SAGA_ID_PREFIX.length();

    public PlaceOrder {
      requireValidOrderId(orderId);
      requireValidCustomerId(customerId);
      if (lines == null || lines.isEmpty()) {
        throw new IllegalArgumentException("lines must not be empty");
      }
      Set<String> products = new HashSet<>();
      for (OrderLine line : lines) {
        if (line == null) {
          throw new IllegalArgumentException("lines must not hold null");
        }
        if (!products.add(line.productId())) {
          throw new IllegalArgumentException("lines must name each product once");
        }
      }
      lines = List.copyOf(lines);
    }

    /**
     * The length rule of an order id: at most {@value #MAX_ORDER_ID_LENGTH} characters, so that the
     * saga id fits. A blank id or one with a control character is the command bus's to refuse. The
     * message never echoes the id.
     */
    public static void requireValidOrderId(String orderId) {
      if (orderId != null && orderId.length() > MAX_ORDER_ID_LENGTH) {
        throw new IllegalArgumentException(
            "orderId must be at most "
                + MAX_ORDER_ID_LENGTH
                + " characters, got "
                + orderId.length());
      }
    }

    /**
     * The length rule of a customer id: at most {@value IdConstraints#MAX_LENGTH} characters, the
     * longest id a registered customer can have, so that the order read model can index it. The
     * message never echoes the id.
     */
    public static void requireValidCustomerId(String customerId) {
      if (customerId != null && customerId.length() > IdConstraints.MAX_LENGTH) {
        throw new IllegalArgumentException(
            "customerId must be at most "
                + IdConstraints.MAX_LENGTH
                + " characters, got "
                + customerId.length());
      }
    }
  }

  /**
   * Confirms a placed order. The fulfillment saga sends it once the payment is captured and every
   * line reserved; the order decider's guard refuses it from anybody else.
   */
  record ConfirmOrder(String orderId) implements OrderCommand {}

  record ShipOrder(String orderId) implements OrderCommand {}

  record DeliverOrder(String orderId) implements OrderCommand {}

  record CancelOrder(String orderId, String reason) implements OrderCommand {}

  /**
   * One line of an order to place. The constructor checks the product id, so every app that builds
   * a {@code PlaceOrder} applies the same rule: a client-supplied product id must become a valid
   * inventory id. The saga reserves stock on the inventory aggregate whose id is the product id,
   * and the inventory extractor builds that id with {@code AggregateId.of}, which refuses a control
   * character or an id longer than 255 characters. Refused only there, the order would already be
   * placed and paid for, and the saga would cancel it and the cancellation refund it. Refused here,
   * the order endpoint answers {@code 400} and nothing is written. The message never echoes the id.
   *
   * <p>The order endpoints take a product and a quantity from the client and the unit price from
   * the product catalogue.
   *
   * <p>{@link OrderEvent.OrderLine}, the line an {@code OrderPlaced} event records, has no such
   * rule: it is rebuilt from the event log and from saga state, where a rule would make a stored
   * order unreadable instead of stopping a write.
   */
  record OrderLine(String productId, int quantity, Money unitPrice) {

    /** The longest product id: it is the inventory aggregate id, so the id bound applies as is. */
    public static final int MAX_PRODUCT_ID_LENGTH = IdConstraints.MAX_LENGTH;

    public OrderLine {
      requireValidProductId(productId);
      if (quantity <= 0) {
        throw new IllegalArgumentException("quantity must be positive, got " + quantity);
      }
      if (unitPrice == null || unitPrice.amount() == null || unitPrice.amount().signum() <= 0) {
        throw new IllegalArgumentException("unitPrice must be positive");
      }
    }

    /**
     * The rule a product id of an order line follows: present, at most {@value
     * #MAX_PRODUCT_ID_LENGTH} characters, no control character. The message never echoes the id.
     */
    public static void requireValidProductId(String productId) {
      if (productId == null || productId.isBlank()) {
        throw new IllegalArgumentException("productId is required");
      }
      if (productId.length() > MAX_PRODUCT_ID_LENGTH) {
        throw new IllegalArgumentException(
            "productId must be at most "
                + MAX_PRODUCT_ID_LENGTH
                + " characters, got "
                + productId.length());
      }
      IdConstraints.requireNoControlCharacters(productId, "productId");
    }
  }
}
```

`PlaceOrder` carries `OrderLine` records from the command layer. Notice that `OrderCommand.OrderLine` and `OrderEvent.OrderLine` are separate types even though they have the same shape — a command's line is an intent; an event's line is a recorded fact. The decider maps one to the other explicitly rather than sharing a mutable DTO.

The constructors refuse what the saga could not process. `PlaceOrder` refuses an empty line list (`lines must not be empty`), a `null` line, and two lines of one product (`lines must name each product once`): stock is reserved per order and product, so two lines of one product would be reserved once. `OrderLine` refuses a quantity that is not positive and a unit price that is missing, zero or negative. Every message names the rule and never echoes a product id. `requireValidProductId` is the product id rule on its own, so any code that has only a product id applies the same check with the same message.

`ConfirmOrder` is not a command for a client. An order is confirmed once its payment is captured and every line reserved, and the one who knows that is the fulfillment saga of Chapter 11, which sends it. The order decider refuses it from anybody else (its `guard`, Step 2), and the REST controller has no endpoint for it (Step 5). A client never sends a price either: the order endpoint names products and quantities, and the unit price of each line comes from the product catalogue (Step 5).

The two types differ in one rule. The constructor of `OrderCommand.OrderLine` checks the product id. The id must not be blank, must not contain a control character (C0 `U+0000`–`U+001F`, DEL `U+007F` or C1 `U+0080`–`U+009F`), and must be at most 255 characters. Otherwise the constructor throws an `IllegalArgumentException`, and the message names the rule without echoing the id. The order endpoints of all three apps build their lines with this constructor, so they apply the same rule and cannot drift apart. The `IllegalArgumentException` handler from chapter 1 answers `400 Bad Request` before anything is written.

The product id gets this check because it later becomes the id of another aggregate. In chapter 11 the payment saga reserves stock for each line, and the inventory extractor of the same chapter routes that reservation to the `inventory` aggregate whose id is the product id. The extractor builds that id with `AggregateId.of`, which refuses a control character or an id longer than 255 characters (chapter 2), so the product id is bound by the same rule. Without the check here, such an id would be refused only when the saga reserves stock. By then the saga has already captured the payment, so it would refund it and cancel the order. `IdConstraints` is the framework class that `AggregateId.of` uses for its charset rule. `OrderEvent.OrderLine` has no such rule, because it is rebuilt from the event log, and a rule there would make a stored order unreadable instead of stopping a write.

`PlaceOrder` has a rule of its own, on the order id. The order stream takes any id that `AggregateId.of` accepts, up to 255 characters, but `OrderPlaced` starts the fulfillment saga of chapter 11, and that saga is identified by `"fulfillment-" + orderId`. A `SagaId` holds 255 characters at most, and the twelve-character prefix leaves 243 for the order id. The constructor of `PlaceOrder` throws an `IllegalArgumentException` for a longer order id (`MAX_ORDER_ID_LENGTH`), and the message names the rule without echoing the id. The order endpoints build the command with this constructor too, so they answer `400 Bad Request` and write nothing. Without the check, an order id of 244 to 255 characters would be placed and its saga could never start: the saga runner would quarantine `OrderPlaced` as a poison event, and the order would stay `CREATED` with no payment and no confirmation. The constructor leaves a blank order id and one with a control character to the command bus, where the order id extractor refuses both with `AggregateId.of` before anything is written (chapter 2). The customer id has a length rule too: at most 255 characters (`requireValidCustomerId`), the longest id a registered customer can have. The order read model of Step 5b indexes it for the customer's order list, and a database index entry holds a bounded number of bytes, so a longer customer id would be stored in `OrderPlaced` and then fail every save of the order's row, which halts the projection; refused here, the endpoint answers `400` and nothing is written. `SAGA_ID_PREFIX` is the prefix the saga builds and matches its ids with, so the bound and the saga cannot drift apart. The payment id `"pay-" + orderId` is eight characters shorter than the saga id, so it fits whenever the saga id does.

### OrderEvent

Create `domain/src/main/java/org/streamrune/ecommerce/domain/order/OrderEvent.java`:

```java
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
```

`OrderPlaced` includes the computed `total` so any downstream projection can display the order value without re-running the multiplication. Compute in the decider, record in the event.

`OrderShipped`, `OrderCancelled` and `OrderCancellationReapplied` carry the order's `lines`. They start work per line: a shipment commits the stock reserved for each line, and the undo of a cancellation releases it. `OrderCancellationReapplied` is the cancellation of an order already cancelled: the order's state stays as it is (`evolve` returns it unchanged), and the event exists so that the undo can run once more. The decider copies the lines from the order's state into the event, so the code that reacts to the event needs neither a query nor the order's stream. Each keeps a missing `lines` readable as an empty list (a compact constructor, not a rule), and a cancellation of an id nobody placed has no lines.

### OrderState

Create `domain/src/main/java/org/streamrune/ecommerce/domain/order/OrderState.java`:

```java
package org.streamrune.ecommerce.domain.order;

import java.util.List;
import org.streamrune.core.AggregateState;
import org.streamrune.core.types.AggregateType;
import org.streamrune.ecommerce.domain.common.Money;

public record OrderState(
    String orderId,
    String customerId,
    List<OrderEvent.OrderLine> lines,
    Money total,
    OrderStatus status)
    implements AggregateState {
  /** The aggregate type the order decider is registered under: streams are order:<orderId>. */
  public static final AggregateType TYPE = AggregateType.of("order");

  public OrderState() {
    this(null, null, List.of(), null, OrderStatus.CREATED);
  }

  public OrderState withStatus(OrderStatus newStatus) {
    return new OrderState(orderId, customerId, lines, total, newStatus);
  }
}
```

Two things worth noting. First, the no-arg constructor establishes the initial state: no data, status `CREATED`. `decide` for `PlaceOrder` will read this initial state and immediately produce an `OrderPlaced` event; the `evolve` call that follows populates the real field values. Second, `withStatus` is a convenience method that copies all fields except `status`. The `evolve` method uses it for every transition after `OrderPlaced`.

---

## Step by Step

### Step 1 — Write the tests first

The `DeciderFixture` gives you a TDD workflow with no boilerplate. Write the test class before you write `OrderDecider`.

Create `commands/src/test/java/org/streamrune/ecommerce/commands/order/OrderDeciderTest.java`:

```java
package org.streamrune.ecommerce.commands.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.DomainException;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.order.*;
import org.streamrune.test.DeciderFixture;

class OrderDeciderTest {

  private final DeciderFixture<OrderCommand, OrderState, OrderEvent> fixture =
      DeciderFixture.of(new OrderDecider());

  private static final Money TEN_USD = new Money(BigDecimal.TEN, "USD");

  private OrderEvent.OrderPlaced placed() {
    return new OrderEvent.OrderPlaced(
        "o-1",
        "c-1",
        List.of(new OrderEvent.OrderLine("p-1", 2, TEN_USD)),
        new Money(BigDecimal.valueOf(20), "USD"));
  }

  @Test
  void placeOrder_emitsOrderPlaced() {
    fixture
        .given()
        .when(
            new OrderCommand.PlaceOrder(
                "o-1", "c-1", List.of(new OrderCommand.OrderLine("p-1", 2, TEN_USD))))
        .expectState(
            s -> {
              assertThat(s.status()).isEqualTo(OrderStatus.CREATED);
              assertThat(s.total().amount()).isEqualByComparingTo(BigDecimal.valueOf(20));
            });
  }

  @Test
  void placeOrder_existingOrder_throws() {
    fixture
        .given(placed(), new OrderEvent.OrderConfirmed("o-1"))
        .when(
            new OrderCommand.PlaceOrder(
                "o-1", "c-2", List.of(new OrderCommand.OrderLine("p-9", 1, TEN_USD))))
        .expectFailedWith(DomainException.class, "Order already exists: o-1");
  }

  @Test
  void confirmOrder_fromCreated() {
    fixture
        .given(placed())
        .when(new OrderCommand.ConfirmOrder("o-1"))
        .expectEvents(new OrderEvent.OrderConfirmed("o-1"))
        .expectState(s -> assertThat(s.status()).isEqualTo(OrderStatus.CONFIRMED));
  }

  @Test
  void confirmOrder_notCreated_throws() {
    fixture
        .given(placed(), new OrderEvent.OrderConfirmed("o-1"))
        .when(new OrderCommand.ConfirmOrder("o-1"))
        .expectException(DomainException.class);
  }

  @Test
  void shipOrder_fromConfirmed() {
    fixture
        .given(placed(), new OrderEvent.OrderConfirmed("o-1"))
        .when(new OrderCommand.ShipOrder("o-1"))
        .expectEvents(new OrderEvent.OrderShipped("o-1", placed().lines()));
  }

  @Test
  void shipOrder_carriesTheLines() {
    fixture
        .given(placed(), new OrderEvent.OrderConfirmed("o-1"))
        .when(new OrderCommand.ShipOrder("o-1"))
        .expectProduced(
            events ->
                assertThat(events)
                    .containsExactly(new OrderEvent.OrderShipped("o-1", placed().lines())),
            s -> assertThat(s.status()).isEqualTo(OrderStatus.SHIPPED));
  }

  @Test
  void shipOrder_notConfirmed_throws() {
    fixture
        .given(placed())
        .when(new OrderCommand.ShipOrder("o-1"))
        .expectException(DomainException.class);
  }

  @Test
  void deliverOrder_fromShipped() {
    fixture
        .given(
            placed(),
            new OrderEvent.OrderConfirmed("o-1"),
            new OrderEvent.OrderShipped("o-1", placed().lines()))
        .when(new OrderCommand.DeliverOrder("o-1"))
        .expectEvents(new OrderEvent.OrderDelivered("o-1"));
  }

  @Test
  void cancelOrder_fromCreated() {
    fixture
        .given(placed())
        .when(new OrderCommand.CancelOrder("o-1", "Changed mind"))
        .expectEvents(new OrderEvent.OrderCancelled("o-1", "Changed mind", placed().lines()));
  }

  @Test
  void cancelOrder_confirmed_carriesTheLines() {
    OrderEvent.OrderPlaced twoLines =
        new OrderEvent.OrderPlaced(
            "o-1",
            "c-1",
            List.of(
                new OrderEvent.OrderLine("p-1", 2, TEN_USD),
                new OrderEvent.OrderLine("p-2", 1, TEN_USD)),
            new Money(BigDecimal.valueOf(30), "USD"));
    fixture
        .given(twoLines, new OrderEvent.OrderConfirmed("o-1"))
        .when(new OrderCommand.CancelOrder("o-1", "why"))
        .expectEvents(new OrderEvent.OrderCancelled("o-1", "why", twoLines.lines()));
  }

  @Test
  void cancelOrder_cancelled_reappliesTheCancellation() {
    fixture
        .given(placed(), new OrderEvent.OrderCancelled("o-1", "first", placed().lines()))
        .when(new OrderCommand.CancelOrder("o-1", "second"))
        .expectEvents(new OrderEvent.OrderCancellationReapplied("o-1", "second", placed().lines()));
  }

  @Test
  void cancelOrder_reapplied_isReappliedAgainAndTheOrderStaysCancelled() {
    fixture
        .given(
            placed(),
            new OrderEvent.OrderCancelled("o-1", "first", placed().lines()),
            new OrderEvent.OrderCancellationReapplied("o-1", "second", placed().lines()))
        .when(new OrderCommand.CancelOrder("o-1", "third"))
        .expectEvents(new OrderEvent.OrderCancellationReapplied("o-1", "third", placed().lines()))
        .expectState(s -> assertThat(s.status()).isEqualTo(OrderStatus.CANCELLED));
  }

  @Test
  void cancelOrder_shipped_isRefused() {
    fixture
        .given(
            placed(),
            new OrderEvent.OrderConfirmed("o-1"),
            new OrderEvent.OrderShipped("o-1", placed().lines()))
        .when(new OrderCommand.CancelOrder("o-1", "Too late"))
        .expectFailedWith(DomainException.class, "Cannot cancel SHIPPED orders");
  }

  @Test
  void cancelOrder_delivered_throws() {
    fixture
        .given(
            placed(),
            new OrderEvent.OrderConfirmed("o-1"),
            new OrderEvent.OrderShipped("o-1", placed().lines()),
            new OrderEvent.OrderDelivered("o-1"))
        .when(new OrderCommand.CancelOrder("o-1", "Too late"))
        .expectFailedWith(DomainException.class, "Cannot cancel DELIVERED orders");
  }

  // An order that was never placed is not confirmed, shipped or delivered: its empty state reads
  // CREATED, so without the check ConfirmOrder would open a stream for an id nobody placed.

  @Test
  void confirmOrder_neverPlaced_throws() {
    fixture
        .given()
        .when(new OrderCommand.ConfirmOrder("o-none"))
        .expectFailedWith(DomainException.class, "Order not found: o-none");
  }

  @Test
  void shipOrder_neverPlaced_throws() {
    fixture
        .given()
        .when(new OrderCommand.ShipOrder("o-none"))
        .expectFailedWith(DomainException.class, "Order not found: o-none");
  }

  @Test
  void deliverOrder_neverPlaced_throws() {
    fixture
        .given()
        .when(new OrderCommand.DeliverOrder("o-none"))
        .expectFailedWith(DomainException.class, "Order not found: o-none");
  }

  @Test
  void cancelOrder_neverPlaced_isAcceptedWithoutLines() {
    // CancelOrder is the last step of the fulfillment saga's compensation, and a refused
    // compensation command ends the saga FAILED: the decider accepts it for any order that is not
    // shipped or delivered, an id nobody placed included.
    fixture
        .given()
        .when(new OrderCommand.CancelOrder("o-none", "Compensation"))
        .expectEvents(new OrderEvent.OrderCancelled("o-none", "Compensation", List.of()));
  }

  @Test
  void placeOrder_afterACancellationOfTheUnplacedId_isRefused() {
    fixture
        .given(new OrderEvent.OrderCancelled("o-1", "x", List.of()))
        .when(
            new OrderCommand.PlaceOrder(
                "o-1", "c-1", List.of(new OrderCommand.OrderLine("p-1", 2, TEN_USD))))
        .expectFailedWith(DomainException.class, "Order already exists: o-1");
  }

  // ConfirmOrder is the fulfillment saga's: it confirms an order once its payment is captured and
  // every line reserved. The guard refuses it from anybody else, whoever the caller is.

  private final OrderDecider decider = new OrderDecider();

  private OrderState placedState() {
    return decider.evolve(decider.initialState(), placed());
  }

  @Test
  void confirmOrder_outsideASagaDispatch_isRefused() {
    assertThatThrownBy(() -> decider.guard(new OrderCommand.ConfirmOrder("o-1"), placedState()))
        .isInstanceOf(AuthorizationException.class)
        .hasMessage("ConfirmOrder is sent by the fulfillment saga only");
  }

  @Test
  void confirmOrder_insideASagaDispatch_isAdmitted() {
    assertThatCode(
            () ->
                ScopedValue.where(StreamRuneContext.SAGA_OWNED, Boolean.TRUE)
                    .run(() -> decider.guard(new OrderCommand.ConfirmOrder("o-1"), placedState())))
        .doesNotThrowAnyException();
  }

  @Test
  void confirmOrder_whereADispatchIsMarkedNotTheSagas_isRefused() {
    // A process manager's command runs with SAGA_OWNED bound to FALSE.
    assertThatThrownBy(
            () ->
                ScopedValue.where(StreamRuneContext.SAGA_OWNED, Boolean.FALSE)
                    .run(() -> decider.guard(new OrderCommand.ConfirmOrder("o-1"), placedState())))
        .isInstanceOf(AuthorizationException.class);
  }

  @Test
  void everyOtherCommand_passesTheGuard() {
    OrderState state = placedState();
    List<OrderCommand> others =
        List.of(
            new OrderCommand.PlaceOrder(
                "o-2", "c-1", List.of(new OrderCommand.OrderLine("p-1", 1, TEN_USD))),
            new OrderCommand.ShipOrder("o-1"),
            new OrderCommand.DeliverOrder("o-1"),
            new OrderCommand.CancelOrder("o-1", "changed my mind"));
    for (OrderCommand command : others) {
      assertThatCode(() -> decider.guard(command, state))
          .as("%s", command)
          .doesNotThrowAnyException();
    }
  }
}
```

Run the tests now — they will all fail because `OrderDecider` does not exist yet. That is expected and correct: the tests describe the contract, the implementation will satisfy it.

```bash
./gradlew :commands:test
```

### Step 2 — Implement OrderDecider

Create `commands/src/main/java/org/streamrune/ecommerce/commands/order/OrderDecider.java`:

```java
package org.streamrune.ecommerce.commands.order;

import java.util.List;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainException;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.order.*;

public class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {

  @Override
  public OrderState initialState() {
    return new OrderState();
  }

  /**
   * {@code ConfirmOrder} is the fulfillment saga's: it confirms an order once its payment is
   * captured and every line reserved. Sent by anybody else it is refused, whoever the caller is.
   */
  @Override
  public void guard(OrderCommand command, OrderState state) {
    if (command instanceof OrderCommand.ConfirmOrder && !StreamRuneContext.isSagaDispatch()) {
      throw new AuthorizationException("ConfirmOrder is sent by the fulfillment saga only");
    }
  }

  @Override
  public List<OrderEvent> decide(OrderCommand cmd, OrderState state) {
    return switch (cmd) {
      case OrderCommand.PlaceOrder c -> {
        // An order id is placed once. Without this check a second PlaceOrder would append another
        // OrderPlaced, and evolve would replace the order's lines and total and reset a confirmed
        // or shipped order to CREATED. An id cancelled before anybody placed it is not placed
        // afterwards: its stream already says CANCELLED.
        if (state.orderId() != null || state.status() == OrderStatus.CANCELLED) {
          throw new DomainException("Order already exists: " + c.orderId());
        }
        List<OrderEvent.OrderLine> eventLines =
            c.lines().stream()
                .map(l -> new OrderEvent.OrderLine(l.productId(), l.quantity(), l.unitPrice()))
                .toList();
        Money total =
            c.lines().stream()
                .map(l -> l.unitPrice().multiply(l.quantity()))
                .reduce(new Money(java.math.BigDecimal.ZERO, "USD"), Money::add);
        yield List.of(new OrderEvent.OrderPlaced(c.orderId(), c.customerId(), eventLines, total));
      }

      case OrderCommand.ConfirmOrder c -> {
        requirePlaced(state, c.orderId());
        if (state.status() != OrderStatus.CREATED) {
          throw new DomainException(
              "Can only confirm CREATED orders, current status: " + state.status());
        }
        yield List.of(new OrderEvent.OrderConfirmed(c.orderId()));
      }

      case OrderCommand.ShipOrder c -> {
        requirePlaced(state, c.orderId());
        if (state.status() != OrderStatus.CONFIRMED) {
          throw new DomainException(
              "Can only ship CONFIRMED orders, current status: " + state.status());
        }
        yield List.of(new OrderEvent.OrderShipped(c.orderId(), state.lines()));
      }

      case OrderCommand.DeliverOrder c -> {
        requirePlaced(state, c.orderId());
        if (state.status() != OrderStatus.SHIPPED) {
          throw new DomainException(
              "Can only deliver SHIPPED orders, current status: " + state.status());
        }
        yield List.of(new OrderEvent.OrderDelivered(c.orderId()));
      }

      case OrderCommand.CancelOrder c -> {
        // No requirePlaced here: a cancellation of an id nobody placed is recorded and undoes
        // nothing, and a compensation command the decider refuses ends the saga FAILED instead of
        // COMPENSATED. A shipped or delivered order is not cancelled. The first cancellation is
        // the order's OrderCancelled. A cancelled order is accepted again, as
        // OrderCancellationReapplied: the order stays as it is, and the event runs the undo of the
        // order's money and stock once more, so a reservation stored after the earlier undo ran
        // is released.
        if (state.status() == OrderStatus.SHIPPED || state.status() == OrderStatus.DELIVERED) {
          throw new DomainException("Cannot cancel " + state.status() + " orders");
        }
        if (state.status() == OrderStatus.CANCELLED) {
          yield List.of(
              new OrderEvent.OrderCancellationReapplied(c.orderId(), c.reason(), state.lines()));
        }
        yield List.of(new OrderEvent.OrderCancelled(c.orderId(), c.reason(), state.lines()));
      }
    };
  }

  /**
   * An order that was never placed is not confirmed, shipped or delivered. Its empty state reads
   * {@code CREATED}, so without this check {@code ConfirmOrder} would open a stream for an id
   * nobody placed.
   */
  private static void requirePlaced(OrderState state, String orderId) {
    if (state.orderId() == null) {
      throw new DomainException("Order not found: " + orderId);
    }
  }

  @Override
  public OrderState evolve(OrderState state, OrderEvent evt) {
    return switch (evt) {
      case OrderEvent.OrderPlaced e ->
          new OrderState(e.orderId(), e.customerId(), e.lines(), e.total(), OrderStatus.CREATED);
      case OrderEvent.OrderConfirmed e -> state.withStatus(OrderStatus.CONFIRMED);
      case OrderEvent.OrderShipped e -> state.withStatus(OrderStatus.SHIPPED);
      case OrderEvent.OrderDelivered e -> state.withStatus(OrderStatus.DELIVERED);
      case OrderEvent.OrderCancelled e -> state.withStatus(OrderStatus.CANCELLED);
      case OrderEvent.OrderCancellationReapplied e -> state;
    };
  }
}
```

`guard` runs before `decide`, on every command the bus executes. It refuses `ConfirmOrder` unless the command is a saga's: `StreamRuneContext.isSagaDispatch()` is `true` only while a saga dispatches a command, on every attempt of its step, and `false` for a request, a process manager or a test that calls the bus. The refusal is an `AuthorizationException`. It extends `DomainException`, so the `GlobalExceptionHandler` of chapter 1 answers it with `400` until Chapter 9 gives it a handler of its own that answers `403`. The decider stays pure: `decide` and `evolve` read nothing but the command, the state and the event.

The `decide` cases enforce the state machine: each case checks `state.status()` before accepting the command. `PlaceOrder` checks `state.orderId()` instead, the same creation guard as `CreateProduct` (chapter 2) and `RegisterCustomer` (chapter 6): an order id is placed once. Here the guard protects more than the data, because `evolve` for `OrderPlaced` builds a fresh state in `CREATED` — without it, a second `PlaceOrder` for a shipped order would put it back at the start of its lifecycle with other lines and another total. `requirePlaced` is the other half of that guard: the empty state of an id nobody placed reads `CREATED`, so `ConfirmOrder` would pass the status check and open a stream for an order that does not exist. Confirming, shipping and delivering such an id are refused with `Order not found`. `CancelOrder` is deliberately left out of `requirePlaced`: in Chapter 11 it becomes the last step of the fulfillment saga's compensation, and a compensation command the decider refuses ends the saga `FAILED` instead of `COMPENSATED`, so a cancellation of an id nobody placed is recorded (with no lines) and undoes nothing. A shipped or delivered order is the one thing it refuses (`Cannot cancel SHIPPED orders`), and a cancelled order is accepted again as `OrderCancellationReapplied`. For the same reason `PlaceOrder` also refuses an id whose stream already says `CANCELLED`: an id cancelled before anybody placed it is not placed afterwards. The `evolve` cases are simpler — they update state unconditionally because a stored event is already a fact; the validity check happened before it was written.

Run the tests again:

```bash
./gradlew :commands:test
```

All the tests should pass. If `shipOrder_notConfirmed_throws` fails, check that the guard in `ShipOrder` checks for `CONFIRMED` (not `CREATED`).

### Step 3 — Configure SnapshotPolicy in the CommandBus

Open `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/StreamRuneConfig.java` and locate the `VirtualThreadCommandBus` builder. Add `.snapshotPolicy(SnapshotPolicy.everyNEvents(5))` (`SnapshotPolicy` is in `org.streamrune.core`, which the file imports whole). With the order registration of Step 4 the bean reads:

```java
@Bean
public VirtualThreadCommandBus commandBus(
    EventStore store,
    EventTypeRegistry eventTypeRegistry,
    BeanValidationInterceptor validation) {
  return VirtualThreadCommandBus.builder()
      .eventStore(store)
      .eventTypeRegistry(eventTypeRegistry)
      .interceptors(validation)
      .snapshotPolicy(SnapshotPolicy.everyNEvents(5))
      .register(
          ProductState.TYPE,
          ProductCommand.class,
          cmd ->
              AggregateId.of(
                  switch (cmd) {
                    case ProductCommand.CreateProduct c -> c.productId();
                    case ProductCommand.UpdatePrice c -> c.productId();
                    case ProductCommand.DiscontinueProduct c -> c.productId();
                  }),
          new ProductDecider())
      .register(
          OrderState.TYPE,
          OrderCommand.class,
          cmd ->
              AggregateId.of(
                  switch (cmd) {
                    case OrderCommand.PlaceOrder c -> c.orderId();
                    case OrderCommand.ConfirmOrder c -> c.orderId();
                    case OrderCommand.ShipOrder c -> c.orderId();
                    case OrderCommand.DeliverOrder c -> c.orderId();
                    case OrderCommand.CancelOrder c -> c.orderId();
                  }),
          new OrderDecider())
      .register(
          CustomerState.TYPE,
          CustomerCommand.class,
          cmd ->
              AggregateId.of(
                  switch (cmd) {
                    case CustomerCommand.RegisterCustomer c -> c.customerId();
                    case CustomerCommand.UpdateProfile c -> c.customerId();
                    case CustomerCommand.RequestDataExport c -> c.customerId();
                    case CustomerCommand.ForgetCustomer c -> c.customerId();
                  }),
          new CustomerDecider())
      .build();
}
```

`SnapshotPolicy.everyNEvents(5)` tells the `CommandBus` to write a snapshot once an individual aggregate stream reaches five events since its last snapshot. The count is **per stream**, not a global event total. You can tune this number. Lower values mean more snapshot writes but shorter replay windows; higher values reduce write overhead at the cost of longer worst-case replays. Production systems often set this to a larger value; five is a reasonable starting point and aligns with the verification scenario in Step 6.

The snapshot policy is global for the bus — it applies to every registered aggregate. There is currently no per-aggregate override: `register` takes only the aggregate type, the command type, the aggregate id extractor, and the decider.

### Step 4 — Register the Order decider

Still in `StreamRuneConfig.java`, register `OrderDecider` in the `commandBus` builder alongside `ProductDecider`:

```java
.register(
    OrderState.TYPE,
    OrderCommand.class,
    cmd ->
        AggregateId.of(
            switch (cmd) {
              case OrderCommand.PlaceOrder c -> c.orderId();
              case OrderCommand.ConfirmOrder c -> c.orderId();
              case OrderCommand.ShipOrder c -> c.orderId();
              case OrderCommand.DeliverOrder c -> c.orderId();
              case OrderCommand.CancelOrder c -> c.orderId();
            }),
    new OrderDecider())
```

The first argument to `register` is the aggregate type `OrderState.TYPE`; the third is the id extractor — a `Function<C, AggregateId>` that maps a command to the id of the aggregate instance it targets. Every `OrderCommand` carries an `orderId` field, so every variant returns `c.orderId()`. The `CommandBus` combines the type and that id into the stream, `order:order-1`, and loads it from the event store before calling `decide`.

### Step 4a — Register the Order events in the EventTypeRegistry

Just as you did for products (chapter 2) and customers (chapter 6, Step 5), register the Order events in the `SimpleEventTypeRegistry` inside the `eventTypeRegistry` bean. **This is required** — the command bus names every event through this registry, and an event class the registry cannot name is refused before anything is stored: the command fails with `UnregisteredEventClassException` (answered `500` for now; dead-lettered once the app configures a dead-letter queue in chapter 14), so without the registration the very first `POST /api/orders` fails at runtime even though everything compiles. The event store reads events back through the same registry.

```java
.registerSealed(org.streamrune.ecommerce.domain.order.OrderEvent.class)
```

The call registers the six records of the sealed `OrderEvent` interface under their simple names, `OrderPlaced` to `OrderCancellationReapplied`; `OrderEvent.OrderLine` is a record nested in the interface that does not implement it, so it is not an event and is not registered. The listing names the interface by its full name, as for products and customers, so no import is needed.

Snapshots need one more registration. The event store saves a snapshot under the name the registry gives the state class, the name passed to `registerState` (here `ProductState`, `OrderState`, `CustomerState`), and refuses to write one for a state class that has no registered name. The command still succeeds and its events stay committed, but no snapshot is stored: the bus logs `Snapshot save failed after commit` with an `UnregisteredEventClassException` ("No state type name is registered for ...: register the class in the EventTypeRegistry ... before it is stored"), and every later snapshot attempt fails the same way. Register each aggregate state in the same builder:

```java
.registerState("ProductState", ProductState.class)
.registerState("OrderState", OrderState.class)
.registerState("CustomerState", CustomerState.class)
```

Chapters 11 and 13 add the payment and inventory states as they add those aggregates.

A snapshot holds the aggregate's state as plain JSON, decrypted. For `OrderState` that adds nothing the events do not already hold in the clear, but `CustomerState` carries the customer's name, email, address and phone: once the customer's stream is snapshotted, deleting the key (chapter 7) leaves those fields readable in `snapshot_store`. The forget service of chapter 7 therefore runs a `PostgresSnapshotStorePurger` for the customer's stream, which empties the snapshot's state and raises its purge generation, so a command that loaded the customer before the forget cannot store the old state again; the demo wires it in all three apps. That purger is in place before this chapter turns snapshots on. The framework requires that decision: a `ForgetSubjectService` is not built without a snapshot purger, or without `withoutSnapshotPurge()` for an application that never stores a snapshot (the integrations read it as the property `streamrune.gdpr.snapshot-purge`, `required` by default and `none` for that statement), because a snapshot holds state in the clear that deleting the key does not reach.

### Step 5 — Add the REST controller

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/controller/OrderCommandController.java`:

```java
package org.streamrune.ecommerce.spring.controller;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.streamrune.ecommerce.commands.order.OrderPricing;
import org.streamrune.ecommerce.domain.order.OrderCommand;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * The order commands. The price of each line comes from the product catalogue ({@link
 * OrderPricing}). The fulfillment saga confirms an order; there is no endpoint for it.
 */
@RestController
@RequestMapping("/api/orders")
public class OrderCommandController {

  private final VirtualThreadCommandBus commandBus;
  private final OrderPricing orderPricing;

  public OrderCommandController(VirtualThreadCommandBus commandBus, OrderPricing orderPricing) {
    this.commandBus = commandBus;
    this.orderPricing = orderPricing;
  }

  /** A product nobody created, or one that is discontinued, answers {@code 400}. */
  @PostMapping
  public ResponseEntity<Void> placeOrder(@Valid @RequestBody PlaceOrderRequest req) {
    commandBus.execute(
        orderPricing.price(
            req.orderId(),
            req.customerId(),
            req.lines().stream()
                .map(l -> new OrderPricing.RequestedLine(l.productId(), l.quantity()))
                .toList()));
    return ResponseEntity.ok().build();
  }

  @PostMapping("/{id}/ship")
  public ResponseEntity<Void> shipOrder(@PathVariable String id) {
    commandBus.execute(new OrderCommand.ShipOrder(id));
    return ResponseEntity.ok().build();
  }

  @PostMapping("/{id}/deliver")
  public ResponseEntity<Void> deliverOrder(@PathVariable String id) {
    commandBus.execute(new OrderCommand.DeliverOrder(id));
    return ResponseEntity.ok().build();
  }

  @PostMapping("/{id}/cancel")
  public ResponseEntity<Void> cancelOrder(
      @PathVariable String id, @Valid @RequestBody CancelOrderRequest req) {
    commandBus.execute(new OrderCommand.CancelOrder(id, req.reason()));
    return ResponseEntity.ok().build();
  }

  public record PlaceOrderRequest(
      @NotBlank String orderId,
      @NotBlank String customerId,
      @NotEmpty List<@Valid OrderLineRequest> lines) {}

  /** One line as a client asks for it: a product and a quantity; the catalogue sets the price. */
  public record OrderLineRequest(@NotBlank String productId, @Positive int quantity) {}

  public record CancelOrderRequest(String reason) {}
}
```

Each endpoint maps a simple HTTP request to an `OrderCommand` and delegates entirely to the `CommandBus`. No business logic belongs here. The `@Valid` annotation on `PlaceOrderRequest` and `CancelOrderRequest` has Spring MVC validate the request body (chapter 3's web layer), so a malformed request is rejected with `400` before a command is built; the `BeanValidationInterceptor` of chapter 3 then checks the command itself on the bus. There is no `/confirm` endpoint: the fulfillment saga of Chapter 11 confirms an order, and the decider's guard refuses a `ConfirmOrder` from anybody else.

A line of the request names a product and a quantity, and nothing else: `OrderPricing` builds the `PlaceOrder` with each line's unit price taken from the product catalogue. A client that sends a `unitPrice` is not refused; the field is not part of the request record, so it is ignored.

The catalogue is read through `ProductCatalog`, which folds a product's stream with `ProductDecider.evolve`. Create `commands/src/main/java/org/streamrune/ecommerce/commands/product/ProductCatalog.java`:

```java
package org.streamrune.ecommerce.commands.product;

import java.util.List;
import java.util.Objects;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.ecommerce.domain.product.ProductState;

/**
 * The catalogue as the product streams hold it. Another aggregate's command that needs to know a
 * product, the price of an order line or whether an inventory may be touched, asks here before it
 * is sent: the product is read from the event store, not from the product read model, so a product
 * created a moment ago is known at once. The read and the command that follows are two steps, not
 * one transaction: the catalogue has no command that deletes a product, so a product found here
 * still exists when the command runs.
 */
public final class ProductCatalog {

  private static final int PAGE_SIZE = 100;

  private final EventStore eventStore;
  private final ProductDecider products = new ProductDecider();

  public ProductCatalog(EventStore eventStore) {
    this.eventStore = Objects.requireNonNull(eventStore, "eventStore is required");
  }

  /**
   * The product as its stream holds it, folded from its first event; the decider's initial state,
   * whose {@code productId} is {@code null}, for a product nobody created. This reads and folds the
   * whole stream on each call, so its cost grows with the product's history. A product's stream is
   * small in the demo (its creation, a few price changes, perhaps its discontinuation), so the read
   * is cheap here; a catalogue whose products have long histories would read a snapshot or a read
   * model instead, and accept the lag of the read model.
   */
  public ProductState current(String productId) {
    StreamId stream = StreamId.of(ProductState.TYPE, AggregateId.of(productId));
    ProductState state = products.initialState();
    Version after = Version.initial();
    while (true) {
      List<EventEnvelope> page = eventStore.readStream(stream, after, PAGE_SIZE);
      for (EventEnvelope envelope : page) {
        state = products.evolve(state, (ProductEvent) envelope.event());
        after = envelope.version();
      }
      if (page.size() < PAGE_SIZE) {
        return state;
      }
    }
  }

  /**
   * The product as its stream holds it, refused when nobody created it ({@code DomainException}
   * "Product not found: &lt;id&gt;", {@code 400} in the three apps). Order pricing reads the price
   * and the status of each line's product here.
   */
  public ProductState require(String productId) {
    ProductState product = current(productId);
    if (product.productId() == null) {
      throw new DomainException("Product not found: " + productId);
    }
    return product;
  }

  /**
   * Refuses a product id nobody created, as {@link #require} does. The inventory endpoints ask this
   * before they send a command, so no inventory stream is opened for a product the catalogue does
   * not hold.
   */
  public void requireExists(String productId) {
    require(productId);
  }
}
```

Then create `commands/src/main/java/org/streamrune/ecommerce/commands/order/OrderPricing.java`:

```java
package org.streamrune.ecommerce.commands.order;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventStore;
import org.streamrune.ecommerce.commands.product.ProductCatalog;
import org.streamrune.ecommerce.domain.order.OrderCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.domain.product.ProductStatus;

/**
 * Prices an order from the product catalogue. Each line's unit price is the product's price as its
 * event stream holds it when the order is placed; the client names products and quantities only.
 * Read from the event store through {@link ProductCatalog}, not from the product read model, so a
 * product created a moment ago is orderable and a price change applies at once. A product nobody
 * created ("Product not found: &lt;id&gt;"), or one that is discontinued, is refused ({@code
 * DomainException}, {@code 400}). An order id too long for its saga id, a customer id too long to
 * index, a malformed product id and two lines of one product are refused before the store is read.
 */
public final class OrderPricing {

  private final ProductCatalog catalog;

  public OrderPricing(EventStore eventStore) {
    this.catalog = new ProductCatalog(Objects.requireNonNull(eventStore, "eventStore is required"));
  }

  /** One line of an order as a client asks for it: a product and a quantity. */
  public record RequestedLine(String productId, int quantity) {}

  /** The {@code PlaceOrder} for the requested lines, each priced from the catalogue. */
  public OrderCommand.PlaceOrder price(
      String orderId, String customerId, List<RequestedLine> lines) {
    // The rules that need no read come first, so a request they refuse costs no read of the store.
    OrderCommand.PlaceOrder.requireValidOrderId(orderId);
    OrderCommand.PlaceOrder.requireValidCustomerId(customerId);
    if (lines == null || lines.isEmpty()) {
      throw new IllegalArgumentException("lines must not be empty");
    }
    Set<String> products = new HashSet<>();
    for (RequestedLine line : lines) {
      if (line == null) {
        throw new IllegalArgumentException("lines must not hold null");
      }
      OrderCommand.OrderLine.requireValidProductId(line.productId());
      if (!products.add(line.productId())) {
        throw new IllegalArgumentException("lines must name each product once");
      }
    }
    List<OrderCommand.OrderLine> priced = new ArrayList<>(lines.size());
    for (RequestedLine line : lines) {
      ProductState product = catalog.require(line.productId());
      if (product.status() == ProductStatus.DISCONTINUED) {
        throw new DomainException("Product is discontinued");
      }
      priced.add(new OrderCommand.OrderLine(line.productId(), line.quantity(), product.price()));
    }
    return new OrderCommand.PlaceOrder(orderId, customerId, priced);
  }
}
```

`OrderPricing` reads the product's stream from the event store through `ProductCatalog` (`product:<productId>`, page by page) and folds it with `ProductDecider.evolve`, the same fold the command bus runs before a product command. It does so for every line of every order, so the cost of an order grows with the history of the products it names; a product's stream is small in the demo (its creation, a few price changes, perhaps its discontinuation), which is why the read is cheap here although it starts from the first event and does not use the snapshots the command bus takes. It reads the event store, not the product read model, so a product created a moment ago can be ordered at once and a price change applies to the next order; the read model follows the store by up to its polling interval. A product nobody created answers `400 Product not found: <id>`, a discontinued one `400 Product is discontinued`. A price updated between the read and the commit of `PlaceOrder` gives the order the price read, the price at the moment of ordering. The rules that need no read run first: the order id's length (`PlaceOrder.requireValidOrderId`, the rule the `PlaceOrder` constructor applies), each product id (`requireValidProductId`; `@NotBlank` does not catch a control character) and one line per product. A request they refuse answers `400`, costs no read of the store and writes nothing. The Quarkus and Micronaut order controllers declare their request records without validation annotations; they price their lines with the same `OrderPricing`, so the same requests are refused there.

Register it in `StreamRuneConfig`:

```java
@Bean
public OrderPricing orderPricing(EventStore eventStore) {
  return new OrderPricing(eventStore);
}
```

### Step 5a — Create `OrderView` and the page of the order list

Create `queries/src/main/java/org/streamrune/ecommerce/queries/dto/OrderView.java`:

```java
package org.streamrune.ecommerce.queries.dto;

import java.time.Instant;
import java.util.List;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.order.OrderStatus;

public record OrderView(
    String orderId,
    String customerId,
    List<OrderLineView> lines,
    Money total,
    OrderStatus status,
    Instant createdAt,
    Instant updatedAt) {
  public record OrderLineView(String productId, int quantity, Money unitPrice) {}
}
```

**The order list comes in pages.** `GET /api/orders` answers one page at a time, so its answer stays the same size however many orders the store holds. Two small types in `queries` carry the paging: `ListPage`, the page a request asks for, and `OrderPage`, the answer. The request's `page` and `size` arrive as text and `ListPage.parse` reads them, so its limits are the only ones: `page` counts from 0, `size` is 20 when the request names none and at most 100, and a value outside them, one that is not a whole number or a parameter given twice is an `IllegalArgumentException`, which the `GlobalExceptionHandler` of Chapter 1 answers with `400`. The orders come newest first (Step 5b).

Create `queries/src/main/java/org/streamrune/ecommerce/queries/paging/ListPage.java`:

```java
package org.streamrune.ecommerce.queries.paging;

import java.util.List;
import java.util.regex.Pattern;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Sort;

/**
 * Which page of a list a request asks for: {@code page}, counted from 0, and {@code size}, the
 * number of rows on a page. A request that names neither gets the first page of {@value
 * #DEFAULT_SIZE} rows; {@code size} goes up to {@value #MAX_SIZE}. A page past the last row is
 * empty, not an error.
 *
 * <p>The three applications bind every value of the {@code page} and {@code size} query parameters
 * of {@code GET /api/orders} as text and hand them to {@link #parse}, so the defaults, the limits
 * and the answer to a value outside them are the same in every app. A parameter given twice, a
 * value that is not a whole number, a negative {@code page}, a {@code size} outside 1 to {@value
 * #MAX_SIZE} and a page that ends past the largest row offset ({@link Integer#MAX_VALUE}) are an
 * {@link IllegalArgumentException}, which each application answers with {@code 400}. The
 * controllers parse the page before they ask who the caller is, so a malformed request is {@code
 * 400} whoever sends it.
 */
public record ListPage(int page, int size) {

  /** The rows on a page when the request does not say. */
  public static final int DEFAULT_SIZE = 20;

  /** The most rows a page may hold. */
  public static final int MAX_SIZE = 100;

  private static final Pattern WHOLE_NUMBER = Pattern.compile("[+-]?\\d+");

  public ListPage {
    if (page < 0) {
      throw new IllegalArgumentException("page must not be negative");
    }
    if (size < 1 || size > MAX_SIZE) {
      throw new IllegalArgumentException("size must be between 1 and " + MAX_SIZE);
    }
    if (page > lastPage(size)) {
      throw new IllegalArgumentException(
          "page must be at most " + lastPage(size) + " for size " + size);
    }
  }

  /** The largest page of the given size whose rows all lie within the largest row offset. */
  private static int lastPage(int size) {
    return Integer.MAX_VALUE / size - 1;
  }

  /**
   * The page the two query parameters name, each given as the list of its values in the request. A
   * parameter that is absent, or given once and empty, takes its default: page 0, {@value
   * #DEFAULT_SIZE} rows.
   *
   * @throws IllegalArgumentException for a parameter given more than once, a value that is not a
   *     whole number, or one outside the limits
   */
  public static ListPage parse(List<String> page, List<String> size) {
    return new ListPage(number("page", page, 0), number("size", size, DEFAULT_SIZE));
  }

  private static int number(String name, List<String> values, int absent) {
    if (values == null || values.isEmpty()) {
      return absent;
    }
    if (values.size() > 1) {
      throw new IllegalArgumentException(name + " must be given once");
    }
    String value = values.getFirst();
    if (value == null || value.isEmpty()) {
      return absent;
    }
    if (!WHOLE_NUMBER.matcher(value).matches()) {
      throw new IllegalArgumentException(name + " must be a whole number");
    }
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      // A whole number beyond an int: the range check names the limit it is past.
      return value.startsWith("-") ? Integer.MIN_VALUE : Integer.MAX_VALUE;
    }
  }

  /** The framework's page request for this page, in the given order. */
  public PageRequest in(Sort order) {
    return PageRequest.of(page, size, order);
  }
}
```

`in(order)` is the framework's `PageRequest` for the page in a given order. The repository's paged reads (Step 5b) turn it into `ORDER BY … LIMIT ? OFFSET ?` and count the rows for the total in the same statement.

Create `queries/src/main/java/org/streamrune/ecommerce/queries/dto/OrderPage.java`:

```java
package org.streamrune.ecommerce.queries.dto;

import java.util.List;
import org.streamrune.core.Page;

/**
 * One page of the order list, the body of {@code GET /api/orders}: the orders on the page ({@code
 * items}, newest first), the page asked for ({@code page}, counted from 0, and {@code size}), how
 * many orders the caller's list holds in all ({@code total}), and whether a page after this one
 * holds more ({@code hasNext}). A client reads on with {@code page + 1} while {@code hasNext} is
 * {@code true}.
 */
public record OrderPage(List<OrderView> items, int page, int size, long total, boolean hasNext) {

  public OrderPage {
    items = List.copyOf(items);
  }

  /** The body for a page the read model returned. */
  public static OrderPage of(Page<OrderView> rows) {
    return new OrderPage(
        rows.content(), rows.page(), rows.size(), rows.totalElements(), rows.hasNext());
  }
}
```

A client reads on with `page + 1` while `hasNext` is `true`; `total` is the count the repository's page carries anyway. Offset pages are simple and have two properties to know. A list read while orders are placed can show an order again at the top of the next page, because every new order moves the later ones down by one (no order is skipped, since none is deleted). And a deep page costs more than the first: the database still walks the rows before the offset.

### Step 5b — Create `OrderProjection`

Create `projections/src/main/java/org/streamrune/ecommerce/projections/OrderProjection.java`:

```java
package org.streamrune.ecommerce.projections;

import java.time.Instant;
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.Page;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.FieldEquals;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.ecommerce.domain.order.*;
import org.streamrune.ecommerce.queries.dto.OrderView;
import org.streamrune.ecommerce.queries.paging.ListPage;

@org.streamrune.core.ProjectionConfig(
    name = "orders",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class OrderProjection extends BaseProjection {

  public OrderProjection(ProjectionRepository repository) {
    super(repository, "orders");
  }

  @Override
  public void process(List<EventEnvelope> events) {
    for (var envelope : events) {
      if (envelope.event() instanceof OrderEvent evt) {
        switch (evt) {
          case OrderEvent.OrderPlaced e ->
              save(
                  e.orderId(),
                  new OrderView(
                      e.orderId(),
                      e.customerId(),
                      e.lines().stream()
                          .map(
                              l ->
                                  new OrderView.OrderLineView(
                                      l.productId(), l.quantity(), l.unitPrice()))
                          .toList(),
                      e.total(),
                      OrderStatus.CREATED,
                      envelope.metadata().timestamp(),
                      envelope.metadata().timestamp()));
          case OrderEvent.OrderConfirmed e ->
              updateStatus(e.orderId(), OrderStatus.CONFIRMED, envelope.metadata().timestamp());
          case OrderEvent.OrderShipped e ->
              updateStatus(e.orderId(), OrderStatus.SHIPPED, envelope.metadata().timestamp());
          case OrderEvent.OrderDelivered e ->
              updateStatus(e.orderId(), OrderStatus.DELIVERED, envelope.metadata().timestamp());
          case OrderEvent.OrderCancelled e ->
              updateStatus(e.orderId(), OrderStatus.CANCELLED, envelope.metadata().timestamp());
          // A cancellation of an order already cancelled changes nothing the view shows.
          case OrderEvent.OrderCancellationReapplied e -> {}
        }
      }
    }
  }

  private void updateStatus(String id, OrderStatus status, Instant timestamp) {
    findById(id, OrderView.class)
        .ifPresent(
            existing ->
                save(
                    id,
                    new OrderView(
                        existing.orderId(),
                        existing.customerId(),
                        existing.lines(),
                        existing.total(),
                        status,
                        existing.createdAt(),
                        timestamp)));
  }

  public OrderView get(String orderId) {
    return findById(orderId, OrderView.class).orElse(null);
  }

  /**
   * The order of every list of orders: newest first, by {@code createdAt} descending. The
   * repository breaks a tie by the order id, ascending, so the order is total and a page never
   * overlaps the next on a list that does not change. It compares {@code createdAt} as the ISO-8601
   * text the row holds, by code point: time order, except between two instants of the same second
   * whose fractions print with different lengths.
   */
  public static final Sort NEWEST_FIRST =
      new Sort(List.of(new Sort.Order("createdAt", SortDirection.DESC)));

  /** The index that serves an {@code ADMIN}'s whole list, newest first ({@link #page}). */
  public static final ProjectionIndex NEWEST_FIRST_INDEX =
      ProjectionIndex.forSort(ProjectionName.of("orders"), NEWEST_FIRST);

  /**
   * The index that serves one customer's list, newest first ({@link #pageByCustomer}, {@link
   * #newestByCustomer}): the customer id, then {@code createdAt} descending, then the id.
   */
  public static final ProjectionIndex CUSTOMER_NEWEST_FIRST_INDEX =
      ProjectionIndex.forFilter(ProjectionName.of("orders"), "customerId", NEWEST_FIRST);

  /** One page of every order, newest first; the repository sorts and pages the table. */
  public Page<OrderView> page(ListPage page) {
    return repository.findAll(projectionName(), OrderView.class, page.in(NEWEST_FIRST));
  }

  /**
   * One page of one customer's orders, newest first. The repository selects the customer's rows,
   * sorts and pages them in one statement, served by {@link #CUSTOMER_NEWEST_FIRST_INDEX}.
   */
  public Page<OrderView> pageByCustomer(String customerId, ListPage page) {
    return repository.findAllBy(
        projectionName(), OrderView.class, ofCustomer(customerId), page.in(NEWEST_FIRST));
  }

  /**
   * The newest orders of one customer, newest first, at most {@code limit} of them. The first page
   * of {@link #pageByCustomer}: one statement of {@code limit} rows, which also counts the
   * customer's orders through the index, so {@code limit} bounds the rows read, not the database's
   * work.
   *
   * @param limit the most orders to read, from 0 to {@value ListPage#MAX_SIZE}
   * @throws IllegalArgumentException for a {@code limit} below 0 or above {@value
   *     ListPage#MAX_SIZE}
   */
  public List<OrderView> newestByCustomer(String customerId, int limit) {
    if (limit < 0 || limit > ListPage.MAX_SIZE) {
      throw new IllegalArgumentException("limit must be between 0 and " + ListPage.MAX_SIZE);
    }
    return limit == 0 ? List.of() : pageByCustomer(customerId, new ListPage(0, limit)).content();
  }

  private static FieldEquals ofCustomer(String customerId) {
    return FieldEquals.of("customerId", customerId);
  }
}
```

The reads of the list are pages, newest first: `NEWEST_FIRST` sorts by `createdAt` descending, and the repository breaks a tie by the id, so the order is total. `page` asks the repository for one page of every order (`findAll` with a `PageRequest`). `pageByCustomer` asks it for one page of one customer's orders: `findAllBy` takes a `FieldEquals`, an equality on one top-level field of the row, and selects, sorts, pages and counts in one statement, so no other customer's row leaves the database. `newestByCustomer` reads a customer's newest `limit` orders (0 to 100, a page) through the same filter: one statement of `limit` rows. The statement also counts the customer's orders through the index, so `limit` bounds the rows read, not the database's work. The fulfillment list of Chapter 11 uses it, so a customer with thousands of orders reads the list's `limit` rows, not all of them. Both paged reads hand back the framework's `Page`, which knows its total and whether a page follows it. The repository compares a field as the text the row holds, by code point: `createdAt` is ISO-8601 text, which is time order except between two instants of the same second whose fractions print with different lengths.

The order's row shows its payment too, once there is one: Chapter 11 adds the payment aggregate, and its Step 1a gives `OrderView` a payment status that this projection sets from the payment events.

Register the bean in `StreamRuneConfig`:

```java
@Bean
public OrderProjection orderProjection(ProjectionRepository repo) {
  return new OrderProjection(repo);
}
```

**Declare the indexes the two reads need.** Without an index the database reads the whole `orders_view` table for every page: to find one customer's rows, to sort them, and to count them. `OrderProjection` describes the two indexes its reads use, `CUSTOMER_NEWEST_FIRST_INDEX` (`ProjectionIndex.forFilter`: the customer id, then `createdAt` descending, then the id) and `NEWEST_FIRST_INDEX` (`ProjectionIndex.forSort`: `createdAt` descending, then the id). An index is a bean of type `ProjectionIndex`: at startup, before the application answers a request, the framework declares every such bean on the application's `ProjectionRepository`, which creates the index with its table when it does not exist. An index the repository refuses, or one it cannot create, fails the start. Add the two beans to `StreamRuneConfig` (import `org.streamrune.core.projection.ProjectionIndex`):

```java
@Bean
public ProjectionIndex customerOrdersIndex() {
  return OrderProjection.CUSTOMER_NEWEST_FIRST_INDEX;
}

@Bean
public ProjectionIndex ordersIndex() {
  return OrderProjection.NEWEST_FIRST_INDEX;
}
```

The repository builds every index on the same expressions its reads compare, the field's text and the id in code-point order (`COLLATE "C"`). A customer's list is index-backed for the filter, the order and the count. An `ADMIN`'s whole list takes its page from the `createdAt` index but counts every order on each page, a cost that grows with the table. Every index costs a little on every save of the projection, and an index entry holds a bounded number of bytes: an indexed text must stay short, which is why `PlaceOrder` refuses a customer id longer than an id (see `OrderCommand` at the start of this chapter).

And add `"orders"` to the `MultiProjectionRunner`:

```java
@Bean(destroyMethod = "close")
public MultiProjectionRunner projectionRunner(
    EventStore eventStore,
    @Qualifier("streamRuneDefaultReadModelStore") ReadModelStore readModelStore,
    StreamRuneProperties properties,
    AppendSignal appendSignal,
    ProductProjection productProjection,
    OrderProjection orderProjection,
    CustomerProjection customerProjection,
    CacheInvalidator cacheInvalidator) {
  var runner =
      MultiProjectionRunner.builder()
          .eventStore(eventStore)
          .subscriptionConfig(projectionPolling(properties))
          .appendSignal(appendSignal)
          // Every TRANSACTIONAL_LOCAL registration below reads its checkpoint from, and commits
          // its read-model write and its checkpoint in ONE transaction through, the read-model
          // store's pair.
          .register(
              ProjectionName.of("products"),
              new CacheAwareProjection(productProjection, cacheInvalidator),
              ProjectionErrorStrategy.HALT,
              ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
              readModelStore.checkpointTarget())
          .register(
              ProjectionName.of("orders"),
              new CacheAwareProjection(orderProjection, cacheInvalidator),
              ProjectionErrorStrategy.HALT,
              ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
              readModelStore.checkpointTarget())
          .register(
              ProjectionName.of("customers"),
              new CacheAwareProjection(customerProjection, cacheInvalidator),
              ProjectionErrorStrategy.HALT,
              ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
              readModelStore.checkpointTarget())
          .build();
  runner.start();
  return runner;
}
```

The whole class at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 8</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.*;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.ecommerce.commands.customer.CustomerDecider;
import org.streamrune.ecommerce.commands.order.OrderDecider;
import org.streamrune.ecommerce.commands.order.OrderPricing;
import org.streamrune.ecommerce.commands.product.ProductDecider;
import org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster;
import org.streamrune.ecommerce.domain.customer.CustomerCommand;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.domain.order.OrderCommand;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.projections.*;
import org.streamrune.ecommerce.queries.query.ListProducts;
import org.streamrune.postgres.*;
import org.streamrune.runtime.*;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.spring.StreamRuneProperties;

@Configuration(proxyBeanMethods = false)
public class StreamRuneConfig {

  // Spring Boot 4.0 auto-configures Jackson 3.x (tools.jackson.databind.ObjectMapper).
  // StreamRune framework still uses Jackson 2.x — provide the legacy ObjectMapper explicitly.
  @Bean
  public ObjectMapper legacyObjectMapper() {
    return JsonMapper.builder().build();
  }

  /**
   * Per-subject AES-256 crypto engine backing the {@code @Encrypted} fields on {@code
   * CustomerEvent}. Wired into the event store below so PII is encrypted at rest in {@code
   * event_stream.payload}; deleting a subject's key (the forget flow) crypto-shreds that subject.
   * Its {@code encryption_keys}, {@code forgotten_subjects} and {@code erased_key_generations}
   * tables come from the framework's crypto migration series, which the event store factory applies
   * at startup next to its own ({@code streamrune.event-store.schema.auto-initialize}).
   */
  @Bean
  public PostgresCryptoEngine cryptoEngine(DataSource ds) {
    return PostgresCryptoEngine.builder().dataSource(ds).build();
  }

  /**
   * The event registry: the name each event and aggregate state is stored under. The
   * auto-configured {@code postgresEventStoreFactory} picks it up via {@code
   * ObjectProvider<EventTypeRegistry>} and reads events back through it, and {@link #commandBus}
   * names every event it appends through it.
   */
  @Bean
  public EventTypeRegistry eventTypeRegistry() {
    return SimpleEventTypeRegistry.builder()
        // Every event record of a sealed event interface, under its simple name ("ProductCreated")
        .registerSealed(org.streamrune.ecommerce.domain.product.ProductEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.order.OrderEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.customer.CustomerEvent.class)
        // Aggregate states, each named explicitly: the bus snapshots a state under that name and
        // refuses to write a snapshot for a state class that has no registered name.
        .registerState("ProductState", ProductState.class)
        .registerState("OrderState", OrderState.class)
        .registerState("CustomerState", CustomerState.class)
        .build();
  }

  /**
   * Exposes the product-created upcaster so the auto-configured {@code postgresEventStoreFactory}
   * can collect it via {@code ObjectProvider<EventUpcaster>}.
   */
  @Bean
  public EventUpcaster productCreatedUpcaster() {
    return new ProductCreatedUpcaster();
  }

  @Bean
  public PostgresAuditStore auditStore(DataSource ds) {
    return new PostgresAuditStore(ds);
  }

  // Interceptors
  @Bean
  public BeanValidationInterceptor validationInterceptor() {
    var factory = jakarta.validation.Validation.buildDefaultValidatorFactory();
    return new BeanValidationInterceptor(factory.getValidator());
  }

  @Bean
  public VirtualThreadCommandBus commandBus(
      EventStore store,
      EventTypeRegistry eventTypeRegistry,
      BeanValidationInterceptor validation) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(eventTypeRegistry)
        .interceptors(validation)
        .snapshotPolicy(SnapshotPolicy.everyNEvents(5))
        .register(
            ProductState.TYPE,
            ProductCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case ProductCommand.CreateProduct c -> c.productId();
                      case ProductCommand.UpdatePrice c -> c.productId();
                      case ProductCommand.DiscontinueProduct c -> c.productId();
                    }),
            new ProductDecider())
        .register(
            OrderState.TYPE,
            OrderCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case OrderCommand.PlaceOrder c -> c.orderId();
                      case OrderCommand.ConfirmOrder c -> c.orderId();
                      case OrderCommand.ShipOrder c -> c.orderId();
                      case OrderCommand.DeliverOrder c -> c.orderId();
                      case OrderCommand.CancelOrder c -> c.orderId();
                    }),
            new OrderDecider())
        .register(
            CustomerState.TYPE,
            CustomerCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case CustomerCommand.RegisterCustomer c -> c.customerId();
                      case CustomerCommand.UpdateProfile c -> c.customerId();
                      case CustomerCommand.RequestDataExport c -> c.customerId();
                      case CustomerCommand.ForgetCustomer c -> c.customerId();
                    }),
            new CustomerDecider())
        .build();
  }

  // Projections
  @Bean
  public ProductProjection productProjection(ProjectionRepository repo) {
    return new ProductProjection(repo);
  }

  @Bean
  public OrderProjection orderProjection(ProjectionRepository repo) {
    return new OrderProjection(repo);
  }

  /**
   * The indexes of the order list, declared on the projection repository at startup: one customer's
   * orders newest first, and every order newest first (see {@link OrderProjection}).
   */
  @Bean
  public ProjectionIndex customerOrdersIndex() {
    return OrderProjection.CUSTOMER_NEWEST_FIRST_INDEX;
  }

  @Bean
  public ProjectionIndex ordersIndex() {
    return OrderProjection.NEWEST_FIRST_INDEX;
  }

  @Bean
  public CustomerProjection customerProjection(ProjectionRepository repo) {
    return new CustomerProjection(repo);
  }

  /**
   * Read-model purger for the customer subject. {@link ForgetSubjectService} runs it after the
   * encryption key is shredded, deleting the {@code customers_view} row so the forget removes the
   * plaintext PII the projection captured (crypto-shredding alone only kills the ciphertext).
   */
  @Bean
  public CustomerSubjectDataPurger customerSubjectDataPurger(ProjectionRepository repo) {
    return new CustomerSubjectDataPurger(repo);
  }

  /**
   * GDPR Article 17 orchestrator. {@link CustomerCommandController}'s forget endpoint calls {@code
   * forget(customerId, requester)} after emitting {@code ForgetCustomer}: step 1 deletes the
   * subject's key (crypto-shred + terminal-erasure tombstone), step 2 runs every registered purger
   * to remove the subject's read-model rows, step 3 evicts the {@link CachingQueryBus}, so no
   * cached query answer taken before the erasure is served after it. The audit store records each
   * outcome in {@code audit_log} (command_type {@code GDPR_FORGET}).
   */
  @Bean
  public ForgetSubjectService forgetSubjectService(
      PostgresCryptoEngine cryptoEngine,
      PostgresAuditStore auditStore,
      CustomerSubjectDataPurger customerPurger,
      DataSource dataSource,
      CachingQueryBus cachingQueryBus) {
    return ForgetSubjectService.builder()
        .cryptoEngine(cryptoEngine)
        .auditStore(auditStore)
        .purgers(List.of(customerPurger, customerSnapshotPurger(dataSource)))
        .queryCache(cachingQueryBus)
        .build();
  }

  /**
   * Purges the snapshots of a forgotten customer. A snapshot holds the aggregate's state as plain
   * JSON, and {@code CustomerState} carries the customer's name, email, address and phone in the
   * clear (the encryption lives on the events), so the key shred alone leaves them readable in
   * {@code snapshot_store}. The purger empties the state of the customer stream's snapshot row and
   * raises its purge generation, so a command that loaded the customer before the forget cannot
   * store its snapshot again. The customer's stream is {@code customer:<subject id>}.
   */
  static PostgresSnapshotStorePurger customerSnapshotPurger(DataSource dataSource) {
    return new PostgresSnapshotStorePurger(
        dataSource,
        subject -> List.of(StreamId.of(CustomerState.TYPE, AggregateId.of(subject.value()))));
  }

  /**
   * The event store's subscription checkpoints ({@code subscription_checkpoint}), where the event
   * subscriptions keep their positions. The projections keep theirs beside their read models, in
   * the read-model store's {@code readmodel_checkpoint} (see {@link #projectionRunner}).
   */
  @Bean
  public OffsetStore offsetStore(DataSource ds) {
    return new PostgresOffsetStore(ds);
  }

  /**
   * How long a projection waits for an append before it reads the event store anyway: {@code
   * streamrune.polling-interval} plus up to {@code streamrune.polling-jitter} of jitter, five
   * seconds and one second unless configured. They are the two properties the framework's own
   * projection runner reads in the Quarkus and Micronaut apps; this app builds its runner itself,
   * so it hands them over itself. The integration tests set a shorter interval.
   */
  private static SubscriptionConfig projectionPolling(StreamRuneProperties properties) {
    return new SubscriptionConfig(true, properties.pollingInterval(), properties.pollingJitter());
  }

  @Bean(destroyMethod = "close")
  public MultiProjectionRunner projectionRunner(
      EventStore eventStore,
      @Qualifier("streamRuneDefaultReadModelStore") ReadModelStore readModelStore,
      StreamRuneProperties properties,
      AppendSignal appendSignal,
      ProductProjection productProjection,
      OrderProjection orderProjection,
      CustomerProjection customerProjection,
      CacheInvalidator cacheInvalidator) {
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(projectionPolling(properties))
            .appendSignal(appendSignal)
            // Every TRANSACTIONAL_LOCAL registration below reads its checkpoint from, and commits
            // its read-model write and its checkpoint in ONE transaction through, the read-model
            // store's pair.
            .register(
                ProjectionName.of("products"),
                new CacheAwareProjection(productProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .register(
                ProjectionName.of("orders"),
                new CacheAwareProjection(orderProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .register(
                ProjectionName.of("customers"),
                new CacheAwareProjection(customerProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .build();
    runner.start();
    return runner;
  }

  // Query Bus with caching
  @Bean
  public CachingQueryBus cachingQueryBus(ProductProjection productProjection) {
    var simpleQueryBus = new SimpleQueryBus();
    var cachingBus = CachingQueryBus.builder().delegate(simpleQueryBus).build();
    cachingBus.register(ListProducts.class, (ListProducts q) -> productProjection.listAll());
    return cachingBus;
  }

  @Bean
  public CacheInvalidator cacheInvalidator(CachingQueryBus cachingBus) {
    return cachingBus.cacheInvalidator();
  }

  /** Prices every order from the product catalogue, as the product streams hold it. */
  @Bean
  public OrderPricing orderPricing(EventStore eventStore) {
    return new OrderPricing(eventStore);
  }
}
```

</details>

### Step 5c — Create `OrderQueryController`

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/controller/OrderQueryController.java`:

```java
package org.streamrune.ecommerce.spring.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.*;
import org.streamrune.ecommerce.projections.OrderProjection;
import org.streamrune.ecommerce.queries.dto.OrderPage;
import org.streamrune.ecommerce.queries.dto.OrderView;
import org.streamrune.ecommerce.queries.paging.ListPage;

@RestController
@RequestMapping("/api/orders")
public class OrderQueryController {

  private final OrderProjection orderProjection;

  public OrderQueryController(OrderProjection orderProjection) {
    this.orderProjection = orderProjection;
  }

  @GetMapping("/{id}")
  public ResponseEntity<OrderView> getOrder(@PathVariable String id) {
    OrderView order = orderProjection.get(id);
    return order != null ? ResponseEntity.ok(order) : ResponseEntity.notFound().build();
  }

  @GetMapping
  public OrderPage listOrders(
      @RequestParam(required = false) String customerId,
      @RequestParam MultiValueMap<String, String> query) {
    ListPage requested = ListPage.parse(query.get("page"), query.get("size"));
    if (customerId != null) {
      return OrderPage.of(orderProjection.pageByCustomer(customerId, requested));
    }
    return OrderPage.of(orderProjection.page(requested));
  }
}
```

The controller hands every value of `page` and `size` to `ListPage.parse`, as text: a request that names neither gets the first page of 20, and `?size=500`, `?page=two` or `?page=0&page=1` is a `400` with `ListPage`'s message, not Spring's own answer to a parameter it could not convert. The query map binds the values as the request sent them, so a repeated parameter reaches `ListPage` as two values.

### Step 6 — Verify orders and snapshots

Start the application:

```bash
./gradlew :spring-app:bootRun
```

**Create the product the orders name.** The catalogue prices an order, so the product must exist first (the product endpoint of chapter 2):

```bash
curl -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId": "p-mug", "name": "Mug", "description": "A mug", "category": "Kitchen", "price": 12.50}'
```

**Place an order:**

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{
    "orderId": "order-1",
    "customerId": "c-1",
    "lines": [
      {"productId": "p-mug", "quantity": 2}
    ]
  }'
```

`GET /api/orders/order-1` shows the line at `12.50`, the product's price, and a total of `25.00`. The order stays `CREATED` in this chapter: the fulfillment saga of Chapter 11 confirms an order once its payment is captured and its stock reserved, and there is no endpoint that confirms one. `POST /api/orders/order-1/confirm` answers `404 Not Found`.

**Verify that the catalogue is the price list:** an order of a product nobody created answers `400 Bad Request` with the body `Product not found: p-nobody`, and writes nothing:

```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId": "order-4", "customerId": "c-1", "lines": [{"productId": "p-nobody", "quantity": 1}]}'
```

**Verify the state machine guards work — try shipping an unconfirmed order:**

Place a second order and immediately try to ship it:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{
    "orderId": "order-2",
    "customerId": "c-1",
    "lines": [{"productId": "p-mug", "quantity": 1}]
  }'

curl -X POST http://localhost:8080/api/orders/order-2/ship
```

The second `curl` returns `400 Bad Request` with a message like `Can only ship CONFIRMED orders, current status: CREATED`. The state machine guard fired in `decide` before any event was written.

**Read the order list a page at a time.** Two orders exist now, `order-1` and `order-2` (the order of `p-nobody` was refused). The read model follows the event store a moment later (Chapter 5), so repeat the request until `GET /api/orders` holds both:

```bash
curl "http://localhost:8080/api/orders?size=1"
curl "http://localhost:8080/api/orders?page=1&size=1"
curl -i "http://localhost:8080/api/orders?size=500"
```

The first answer is page 0, with `order-2`, the newer, in `items`, `"total": 2` and `"hasNext": true`; the second holds `order-1` and `"hasNext": false`, the last page. Without `page` and `size` the answer is page 0 of 20 orders, both of them, newest first. The third is `400 Bad Request` with the body `size must be between 1 and 100`.

A shipped order cannot be cancelled: once the saga of Chapter 11 confirms orders, ship one and cancel it, and the answer is `400 Bad Request` with the body `Cannot cancel SHIPPED orders` (`OrderDeciderTest#cancelOrder_shipped_isRefused` pins the rule).

**Verify that a bad product id is refused when the order is placed:**

```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{
    "orderId": "order-3",
    "customerId": "c-1",
    "lines": [{"productId": "p-mug\nforged", "quantity": 1}]
  }'
```

The JSON `\n` puts a line feed into the product id. The response is `400 Bad Request` with the body `productId must not contain control characters (U+0000-U+001F, U+007F, U+0080-U+009F)`. `OrderPricing` refused the line before it read the catalogue and before the command reached the bus, so `order-3` has no events.

> **Heads up for chapter 9:** this `/ship` call succeeds in reaching `decide` only because authorization is not wired yet. In the next chapter you will add `@RequireRole("ADMIN")` to `ShipOrder` and `DeliverOrder` and an authorization interceptor that runs *before* `decide`. After that, this same unauthenticated call is rejected by authorization (an `AuthorizationException`) before the lifecycle guard ever runs, so you will need an ADMIN role on the request to see the `400` from the state machine. The other order routes change in Chapter 9 too: placing, cancelling and reading an order become the business of the order's customer or an `ADMIN`, so the calls of this chapter then need the caller's headers (`-H 'X-User-Id: c-1' -H 'X-User-Role: CUSTOMER'` for the customer the orders name) and answer `403` without them.

**Trigger snapshot creation:**

The threshold is counted **per order stream**, so to see a snapshot you have to drive a single order to five events. The happy-path lifecycle produces only four events (placed, confirmed, shipped, delivered), so it does **not** cross the `everyNEvents(5)` threshold on its own, and a shipped order cannot be cancelled. A cancelled order, however, accepts another cancellation, recorded as `OrderCancellationReapplied`. Place a fresh order and cancel it four times, which gives it five events, `OrderPlaced`, `OrderCancelled` and three `OrderCancellationReapplied`:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId": "order-5", "customerId": "c-1", "lines": [{"productId": "p-mug", "quantity": 1}]}'
# 1 event
for i in 1 2 3 4; do
  curl -X POST http://localhost:8080/api/orders/order-5/cancel \
    -H 'Content-Type: application/json' \
    -d "{\"reason\": \"cancel $i\"}"
done
# 5 events on the order-5 stream -> snapshot written
```

The fifth event makes the bus save the order's state as a snapshot (it can do so because the states are registered, Step 4a).

**Inspect the snapshot table:**

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT aggregate_type, aggregate_id, version, created_at FROM snapshot_store ORDER BY created_at DESC LIMIT 5;"
```

You should see a row `order | order-5 | …` with `version` 5 once it crosses the threshold. The `version` column records the event offset at which the snapshot was taken. (Orders that stopped below the threshold — like `order-2` above — never appear here, because the threshold is per stream, not a system-wide total.) The table also holds a row `customer | c-alice | 0`: the forget of Chapter 7 purged Alice's snapshot, and the purger leaves a row with version `0` and no state, which keeps a command that loaded the customer before the forget from storing its snapshot again.

To confirm the snapshot is being used on reads:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT aggregate_type, aggregate_id, COUNT(*) AS event_count FROM event_stream GROUP BY aggregate_type, aggregate_id;"
```

Compare `event_count` against `version` in `snapshot_store`. When `event_count` equals `version`, the `CommandBus` loaded the snapshot and replayed zero trailing events. When `event_count` is larger than `version`, it replayed `event_count - version` events on top of the snapshot.

---

## What We Learned

- **State machine validation in `decide`** is the correct place to enforce lifecycle rules. The guard `if (state.status() != OrderStatus.CONFIRMED) throw new DomainException(...)` runs before any event is written, so an invalid transition is rejected cleanly at the domain boundary. No invalid state ever reaches the event store.

- **`SnapshotPolicy`** is configured once on the `VirtualThreadCommandBus` and applies transparently to every registered aggregate. `SnapshotPolicy.everyNEvents(5)` means the bus writes a snapshot once an individual stream reaches five events since its last snapshot — the count is per stream, not a global total. The decider is unaware: it always receives a fully-reconstructed `AggregateState`, whether that state was assembled from a full replay or from a snapshot plus a short tail.

- **Snapshot storage** uses the same underlying event store. The snapshot record includes the serialised `AggregateState` and the `version` (event offset) at the time of the snapshot. On the next command, the bus reads the snapshot, deserialises the state, then reads only the events with an offset greater than `version` and applies them via `evolve`.

- **Aggregate reconstruction from a snapshot** means the cost of `evolve` is bounded. In the worst case you replay `N - 1` events (one less than the snapshot interval, so 4 with the demo's `everyNEvents(5)`). In the best case you replay zero. A lower `N` in `everyNEvents(N)` reduces the replay window at the cost of more snapshot writes — tune it for your access patterns.

- **`AggregateState` must be serialisable.** `OrderState` is a plain record with primitive fields, a `List`, a `Money` value object, and an enum — all of which serialise cleanly to JSON. If you use custom types in your state record, ensure they have a no-arg constructor or a suitable Jackson deserialiser.

- **`OrderCommand.OrderLine` and `OrderEvent.OrderLine` are separate types.** This duplication is intentional. A command carries intent; an event records a fact. If the command shape changes (for example, a promotion field is added), the event shape can stay stable. The decider mapping between them is the explicit translation layer. Only the command's line checks its product id, because it is built from client input. The event's line is rebuilt from the log, where a check could only make a stored order unreadable.

---

## Next Up

Our order commands are open to everyone. Next, we'll add role-based authorization.
