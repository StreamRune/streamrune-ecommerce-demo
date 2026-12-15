export interface Money {
  amount: number;
  currency: string;
}

/** The catalogue's own status: whether the product is sold. The catalogue holds no stock. */
export type ProductStatus = "AVAILABLE" | "DISCONTINUED";

/**
 * What the storefront says of a product's stock. The backend derives it from
 * the inventory's available units (low below its threshold, out at zero) and
 * from the catalogue's status for a discontinued product.
 */
export type Availability = "IN_STOCK" | "LOW_STOCK" | "OUT_OF_STOCK" | "DISCONTINUED";

/**
 * The storefront's product: the catalogue's fields and the availability the
 * inventory gives it. The public view carries no unit count: the counts are the
 * inventory's (InventoryView), for an ADMIN.
 */
export interface ProductView {
  productId: string;
  name: string;
  description: string;
  category: string;
  price: Money;
  status: ProductStatus;
  availability: Availability;
  createdAt: string;
  updatedAt: string;
}

/**
 * One product's units in the inventory (GET /api/inventory, ADMIN only):
 * `available` can be reserved by an order, `reserved` is held for orders not
 * yet shipped (a confirmed order keeps its units reserved), `committed`
 * belongs to shipped orders.
 */
export interface InventoryView {
  productId: string;
  productName: string;
  available: number;
  reserved: number;
  committed: number;
}

export type OrderStatus = "CREATED" | "CONFIRMED" | "SHIPPED" | "DELIVERED" | "CANCELLED";

export interface OrderLineView {
  productId: string;
  quantity: number;
  unitPrice: Money;
}

/** The status of an order's payment; an order's row has none until the payment is initiated. */
export type PaymentStatus = "PENDING" | "CAPTURED" | "REFUNDED" | "VOIDED" | "FAILED";

export interface OrderView {
  orderId: string;
  customerId: string;
  lines: OrderLineView[];
  total: Money;
  status: OrderStatus;
  paymentStatus: PaymentStatus | null;
  /** Why the order was cancelled, e.g. the stock its reservation was refused for; null otherwise. */
  reason?: string | null;
  createdAt: string;
  updatedAt: string;
}

/**
 * One page of `GET /api/orders`: the orders on the page, newest first; the page
 * (from 0) and its size; how many orders the list holds in all; and whether a
 * page after this one holds more.
 */
export interface OrderPage {
  items: OrderView[];
  page: number;
  size: number;
  total: number;
  hasNext: boolean;
}

export type CustomerStatus = "ACTIVE" | "FORGOTTEN";

export interface CustomerView {
  customerId: string;
  name: string;
  email: string;
  address: string;
  phone: string;
  status: CustomerStatus;
  createdAt: string;
  updatedAt: string;
}

// Domain-specific fulfillment status (OrderFulfillmentStatus on the backend): the step the saga
// reached through the events it applied. The saga DETAIL endpoint (`GET /api/saga/fulfillments/{id}`)
// returns it in `fulfillmentStatus`, from the saga's domain state. A compensation started by the
// deadline applies no event, so a saga compensated at its deadline keeps the step it waited at;
// the lifecycle `status` next to it says COMPENSATED.
export type OrderFulfillmentStatus =
  | "AWAITING_PAYMENT"
  | "AWAITING_INVENTORY"
  | "AWAITING_CONFIRMATION"
  | "CANCELLING"
  | "COMPLETED"
  | "COMPENSATING"
  | "FAILED";

// Framework saga lifecycle status (SagaStatus on the backend): the `saga_state.status` column, which
// every saga type shares, in the framework's lifecycle vocabulary rather than a domain-specific
// one. The saga LIST endpoint (`GET /api/saga/fulfillments`) and the DETAIL endpoint both return it
// in `status`. The saga's own `status()` derivation never returns COMPENSATED or FAULTED: the
// framework writes them, when a compensation ends the saga or a step is quarantined.
export type SagaLifecycleStatus =
  | "STARTED"
  | "RUNNING"
  | "COMPLETED"
  | "COMPENSATING"
  | "COMPENSATED"
  | "FAILED"
  | "FAULTED";

export interface SagaListEntry {
  sagaId: string;
  sagaType: string;
  status: SagaLifecycleStatus;
  state: string;
}

export interface OrderFulfillmentState {
  sagaId: string;
  orderId: string;
  customerId: string;
  paymentId: string;
  orderTotal: Money;
  lines: OrderLineView[];
  /** The products whose stock the saga has reserved so far, once each, in the order of the lines. */
  reservedProductIds: string[];
  fulfillmentStatus: OrderFulfillmentStatus;
  /** The reason the saga cancels the order with when the inventory refuses a line; null otherwise. */
  cancellationReason: string | null;
}

/** `GET /api/saga/fulfillments/{id}`: the saga's lifecycle status next to the fields of its state. */
export interface OrderFulfillmentDetail extends OrderFulfillmentState {
  status: SagaLifecycleStatus;
}

/**
 * One frame of the live feed (GET /api/events/sse): an event of this type
 * happened to an aggregate of this type, and when. The feed is open and cannot
 * ask who is calling, so a frame names no stream: no stream id, no aggregate
 * id, no payload. It is the signal to read again; what changed is read from
 * the guarded endpoints with the session's identity headers.
 */
export interface LiveEvent {
  globalOffset: number;
  aggregateType: string;
  eventType: string;
  timestamp: string;
}

/**
 * One event of the history (GET /api/events, GET /api/events/{type}/{id}),
 * with its payload as the event store reads it: decrypted. ADMIN only.
 */
export interface EventEntry {
  globalOffset: number;
  streamId: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  timestamp: string;
  payload: Record<string, unknown>;
}

export interface AuditEntry {
  /** The audit row's own id: unique per row, whatever the row records. */
  id: number;
  /** Empty for a row a query wrote (for example a `ComplianceReportQuery`). */
  commandId: string;
  commandType: string;
  aggregateId: string;
  userId: string;
  occurredAt: string;
  outcome: string;
  eventCount: number;
}

/**
 * One entry of GET /api/admin/dead-letters: a command that failed on
 * infrastructure and waits for a retry. `commandId` is the id the retry route
 * takes. The entry has more fields (the stored command, trace ids); these are
 * the ones the admin page shows.
 */
export interface DeadLetterEntry {
  commandId: string;
  commandType: string;
  errorType: string;
  errorMessage: string;
  attempts: number;
  dlqAttempts: number;
  firstAttemptAt: string;
  lastAttemptAt: string | null;
}

/** What the retry and discard of a dead-letter entry answer: the outcome, and why when the backend refused. */
export interface DeadLetterRetryAnswer {
  outcome: string;
  message?: string;
}

/**
 * One entry of GET /api/admin/outbox: an integration event waiting for the
 * broker. `payloadType` names the event, e.g. "OrderConfirmed".
 */
export interface OutboxEntry {
  id: string;
  payloadType: string;
  status: string;
  attempts: number;
  createdAt: string;
}

/** GET /api/admin/payment-failure and the answer of both routes that flip the switch. */
export interface PaymentFailureState {
  failureInjected: boolean;
}

/** GET /api/admin/circuit-breaker: the command bus's breaker and the payment gateway's. */
export interface CircuitBreakerState {
  state: string;
  paymentGateway: string;
}

/** GET /api/admin/health. */
export interface HealthState {
  status: string;
}

/** The answer of POST /api/customers/{id}/forget. */
export interface ForgetResult {
  keyDeleted: boolean;
  fullyErased: boolean;
  failedPurgers: string[];
}

export type Role = "ADMIN" | "CUSTOMER" | "GUEST";

export interface RoleState {
  role: Role;
  userId: string | null;
}
