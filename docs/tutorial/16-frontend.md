# Chapter 16: The Frontend

> **What you'll learn:** How the ecommerce demo's Next.js 16 frontend is structured, the four architectural patterns that connect it to the backend (API layer, SSE provider, role provider, permission gate), how each of the ten pages surfaces the backend capabilities you built in earlier chapters, and what "real-time UI" looks like when SSE events automatically invalidate TanStack Query caches.

---

## What We're Building

This chapter is a reference tour, not a build-along. The frontend is already written and lives in `frontend/`. Your job is to run it, understand how it is wired together, and see the backend features from Chapters 1–15 through a browser.

The application is a Next.js 16 app with React 19. It talks to the single Spring Boot backend you built, using plain HTTP for reads and mutations and a persistent SSE connection for real-time updates. There are ten pages, each demonstrating a different slice of the domain:

| Page | What it shows |
|---|---|
| Dashboard | Live stat cards and a scrolling event feed |
| Products | The storefront: price and availability badges, an Order button; read-only for every role |
| Orders | Order lifecycle workflow with expandable rows: every order for an `ADMIN`, a customer's own for a `CUSTOMER` |
| Customers | GDPR features — data export and right to forget: every customer for an `ADMIN`, a customer's own record for a `CUSTOMER` |
| Fulfillment | Saga step visualizer per order: every saga for an `ADMIN`, the sagas of a customer's own orders for a `CUSTOMER` |
| Events | Historical event browser plus live SSE feed |
| Audit | Audit log (ADMIN-only), with a row-count selector |
| Admin | Circuit breaker state, DLQ, outbox, payment failure toggle |
| Admin → Catalog | Create a product (with an optional opening stock), change its price, discontinue it |
| Admin → Inventory | Available, reserved and committed units per product; receive a shipment, adjust with a reason (`ADMIN` only) |

The technology choices are minimal on purpose. The stack is Next.js (16.4), React 19, TanStack Query v5, Tailwind CSS v4, shadcn-style components built on the `@base-ui/react` primitive layer, and the browser's native `EventSource` API — nothing exotic. One thing to note if you inspect the components: the `@base-ui/react` triggers use a render-prop pattern (e.g. `<DialogTrigger render={<Button />}>`) rather than `asChild`.

---

## Setup

The frontend is the demo's own, and you copy it rather than build it (Chapter 1, *What you write and what you copy*). From your project's root, with the clone of the demo's repository beside it:

```bash
cp -R ../streamrune-ecommerce-demo/frontend .
```

The directory holds the Next.js app (`src/`), its `package.json` and lock file, the `Dockerfile` and the Playwright tests (`tests/`). Running it outside Docker needs Node.js 26 with npm, the version its `Dockerfile` and the repository's CI use; the Compose stack below builds it in a `node:26-alpine` image and needs no Node.js on your machine. Make sure the backend is running on `http://localhost:8080`, then start the frontend:

```bash
cd frontend
npm install
npm run dev
# Open http://localhost:3000
```

The rest of the tutorial works from `curl` without the frontend; only the browser steps of Chapter 17 need it. The Compose file below builds it, though, so `docker compose up` needs the `frontend/` directory in place; without it, start the services you need by name (`docker compose up -d postgres rabbitmq backend notifications-service`).

The frontend also joins the Compose stack, for the full run of Chapter 17. `frontend/Dockerfile` builds it, with the backend's address baked in at build time (`NEXT_PUBLIC_API_URL`). Replace `docker-compose.yml` with the stack of this chapter:

```yaml
services:
  postgres:
    image: postgres:17
    environment:
      POSTGRES_DB: streamrune_ecommerce
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 2s
      timeout: 5s
      retries: 10

  rabbitmq:
    image: rabbitmq:3-management
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      # check_port_connectivity, not ping: ping answers as soon as the Erlang node runs, seconds
      # before the AMQP listener accepts connections, and the backend and the notifications
      # service connect the moment this check passes.
      test: ["CMD", "rabbitmq-diagnostics", "-q", "check_port_connectivity"]
      interval: 5s
      timeout: 10s
      retries: 10

  backend:
    build:
      context: .
      dockerfile: Dockerfile.backend
    ports:
      - "8080:8080"
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/streamrune_ecommerce?socketTimeout=32
      SPRING_DATASOURCE_USERNAME: postgres
      SPRING_DATASOURCE_PASSWORD: postgres
      RABBITMQ_HOST: rabbitmq
      RABBITMQ_USERNAME: guest
      RABBITMQ_PASSWORD: guest
      APP_SAGA_FULFILLMENT_TIMEOUT: ${APP_SAGA_FULFILLMENT_TIMEOUT:-15m}
      APP_SAGA_TIMEOUT_POLL_INTERVAL: ${APP_SAGA_TIMEOUT_POLL_INTERVAL:-10s}
      # The export of the spans (false unless set): with true, the backend sends them over OTLP to
      # the jaeger service of the tracing profile.
      MANAGEMENT_TRACING_EXPORT_ENABLED: ${MANAGEMENT_TRACING_EXPORT_ENABLED:-false}
      MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT: http://jaeger:4318/v1/traces
    # The backend starts without the broker: its outbox publisher connects on the first publish.
    # Waiting for the broker lets the first integration events go out at once.
    depends_on:
      postgres:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy

  notifications-service:
    build:
      context: .
      dockerfile: notifications-service/Dockerfile
    ports:
      - "8090:8090"
    environment:
      RABBITMQ_HOST: rabbitmq
      RABBITMQ_USERNAME: guest
      RABBITMQ_PASSWORD: guest
    # The service's SQLite file, /data/notifications.db, outlives the container on this volume.
    volumes:
      - notifications-data:/data
    depends_on:
      rabbitmq:
        condition: service_healthy

  frontend:
    build:
      context: frontend
      dockerfile: Dockerfile
      args:
        NEXT_PUBLIC_API_URL: http://localhost:8080
    ports:
      - "3000:3000"
    depends_on:
      - backend

  # Jaeger, started only with the tracing profile, and the backends' spans exported to it:
  #   MANAGEMENT_TRACING_EXPORT_ENABLED=true docker compose --profile tracing up -d --build
  # Its UI is http://localhost:16686. It takes OTLP over gRPC on 4317 and over HTTP on 4318, where
  # an app started outside Compose sends its spans too, and keeps the traces in memory.
  jaeger:
    profiles: ["tracing"]
    image: jaegertracing/jaeger:2.22.0
    ports:
      - "16686:16686"
      - "4317:4317"
      - "4318:4318"

volumes:
  pgdata:
  notifications-data:
```

The development server above and the `frontend` service both listen on port 3000: run one of them at a time.

The dev server proxies nothing. Every API call goes directly to `http://localhost:8080` (configurable via `NEXT_PUBLIC_API_URL`).

---

## Architecture Patterns

Four files carry most of the architectural weight. Understanding them makes the rest of the codebase easy to navigate.

### API Layer — `src/lib/api.ts`

All HTTP calls flow through a single `apiFetch` wrapper. Before every request it injects two headers that your backend authorization interceptor reads:

- `X-User-Role` — the currently selected role (`GUEST`, `CUSTOMER`, or `ADMIN`)
- `X-User-Id` — the current user's ID: the selected customer for `CUSTOMER`, `admin-1` for `ADMIN`, and none for `GUEST`

The module keeps these values in two module-level variables (`currentRole` and `currentUserId`) that are updated by `setApiAuth(role, userId)`. No React context is consulted at fetch time, which means the values are always current even inside `queryFn` callbacks that run outside the component tree.

> **The browser plays the gateway here.** The backends run in StreamRune's trusted-gateway mode (Chapter 9), so `X-User-Id` is the caller's identity and nothing but the browser vouches for it. Every role that calls a guarded endpoint needs one: an `ADMIN` is the role together with an identity on every endpoint, and a `@RequireRole` command without `X-User-Id` is refused with `Authentication required` whatever `X-User-Role` says, which is why `ADMIN` sends `admin-1` with every request. `X-User-Role` is the demo's role shortcut — the backend's `HeaderUserRoleResolver` believes it as sent. Both are fine for a local showcase and wrong anywhere else: in production a gateway or the backend's own security framework authenticates the user and sets the identity, and the roles come from that authenticated identity, never from a header the browser picks. The same holds for the Orders page's per-customer view: its `?customerId=` filter is a query parameter the browser chooses, not a rule the backend enforces.

The wrapper also handles the two content types the backend returns: JSON responses are parsed with `res.json()`; anything else is returned as text. Any non-2xx status throws an `ApiError` that carries the HTTP status and a message a toast can show as it is: "Not allowed for the selected role (403): …" for a refusal of the access rule, "The backend refused the request (400): …" with the decider's or the validation's own words for a request the backend does not accept, "The backend is busy, try again in a few seconds (503): …" with the backend's reason for a command it refused for a reason that passes — an open circuit breaker, a busy aggregate, a shutdown (Chapter 12, Step 2b) — "Queued for replay; the outcome shows in the admin dead-letter list (503): …" for a keyed command the backend recorded for a replay under its key (`QUEUED_FOR_REPLAY`) — the replay can fail in its turn and wait for an operator, so the toast promises no outcome — and "Not applied: an operator decides whether it is (500): …" for one that waits for an operator: an unkeyed one, or a keyed one sent again once its entry's replays are used up (`AWAITING_OPERATOR`, Chapter 14, Step 3b). The error keeps the body's `reason` beside the status, which `isQueuedForReplay(error)` and `isRefusal(error)` read, and the answer's `Retry-After` in seconds (`retryAfterSeconds`). A browser shows a page of another origin a response header outside a short safelist only when the answer exposes it, so the backend exposes `Retry-After` to `http://localhost:3000` (`exposedHeaders` in `CorsConfig`, Chapter 1, Step 7b; the Quarkus and Micronaut apps set the same in their configuration). A page never fails silently: every mutation's `catch` shows that message.

Named exports like `fetchProducts()`, `placeOrder(body)`, and `togglePaymentFailure()` wrap `apiFetch` and carry full TypeScript types for their arguments and return values. **Those types are the backend's contracts, field for field.** A command's body is typed as the controller's request record reads it — `placeOrder` takes `{ orderId, customerId, lines: [{ productId, quantity }] }` for `PlaceOrderRequest`, `adjustInventory` takes `{ quantityChange, reason }` for `AdjustInventoryRequest`, `updatePrice` takes `{ price }` — and a read is typed as the endpoint answers it, `{ failureInjected }` for the payment-failure switch. This matters more than it looks: the Spring app ignores a JSON field it does not know, so a body that says `quantity` where the record says `quantityChange` is not read as the change the page meant: the backend answers `400 quantityChange is required`. The compiler catches that mistake here, and `tests/e2e/write-contracts.spec.ts` drives every write action through its page and compares the request with the contract.

Three properties of the backend shape the write side:

- **A command answers `200` with an empty body.** The events are stored; what changed is read from the read models. Every command function therefore returns `Promise<void>` (the one exception is `forgetCustomer`, whose answer says whether the erasure is complete, Chapter 7).
- **The client picks the id.** `POST /api/orders`, `POST /api/customers` and `POST /api/products` create nothing under an id of their own: the id is a required field of the request, as in every `curl` example of this tutorial. `src/lib/ids.ts` generates one in the form the seed data uses — `order-`, `cust-` or `prod-` followed by eight hex digits of a random UUID — and the success toast shows it. An id that is taken is the backend's to refuse (`400 … already exists`).
- **An order line names a product and a quantity.** The catalogue sets the price: `POST /api/orders` prices each line from the product's event stream when the order is placed (Chapter 8, Step 5), so the page sends no price, and a figure a client sent would not count. The backend takes one line per product (two lines of one product answer `400`), so the Place Order dialog merges the lines that name one product and sums their quantities before it sends the order.

### SSE Provider — `src/providers/sse-provider.tsx`

`SSEProvider` wraps the entire application. It opens a single `EventSource` to `/api/events/sse` on mount and keeps it alive for the lifetime of the page. This is the one backend call that carries no `X-User-Id` and no `X-User-Role`: an `EventSource` cannot send request headers. The backend therefore keeps the feed open to everyone and sends frames that name no stream and carry no payload (Chapter 15) — a frame is a `LiveEvent`: global offset, aggregate type, event type and timestamp. It tells the page that something of a kind happened, not to whom. The feed is live: a connection starts at the head of the event store, so a page that has just loaded receives no frame until something happens, and its lists come from the queries the pages run on mount. A connection that ends or is refused (the backend answers `503` when its 100 feed connections are taken) is opened again with a growing delay, from one second up to thirty; an `EventSource` does not retry by itself after an answer that is not `200`. Every connection counts its frames from the start: nothing stored before a connection is sent on it, so the page keeps no offset across connections, and a backend whose event store was created again is followed like any other. Two pieces of state are exposed through `useSSE()`: a `connected` boolean for the status dot on the **Event Explorer** item in the sidebar (a small colored dot that pulses green when connected, muted when disconnected), and a `recentEvents` array capped at 50 entries for the live feed widgets.

When an SSE message arrives, the provider does two things. First, it prepends the parsed `LiveEvent` to `recentEvents` — unless its global offset is not above the highest one seen on this connection, so a frame that reaches the page twice is counted once; the count starts again with every connection. Second, it calls `queryClient.invalidateQueries` for every TanStack Query cache key that is affected by the event type. A frame has no id to select one order or one customer by, so the page reads the whole query of that kind again, with the session's identity headers, and the backend answers with what that identity may see. The mapping is encoded in `invalidationKeysFor(eventType)`:

- Product events invalidate `["products"]` and `["inventory"]`: the inventory opens a row with no units for a new product
- Order events invalidate `["orders"]` and `["fulfillment"]`: the saga starts with `OrderPlaced` and ends with `OrderConfirmed` or `OrderCancelled`. `OrderCancellationReapplied`, a cancellation of an order already cancelled, changes no order's row and invalidates `["fulfillment"]` only: when the saga's compensation sent it, the saga's row is finishing its compensation
- Customer events invalidate `["customers"]`
- Payment events (`PaymentInitiated`, `PaymentCaptured`, `PaymentRefunded`, `PaymentFailed`, `PaymentVoided`) invalidate `["orders"]` and `["fulfillment"]`: an order's row shows its payment status
- Inventory events (`ShipmentReceived`, `InventoryAdjusted`, `StockReserved`, `StockReleased`, `StockReservationRefused`, `ReservationConfirmed`) invalidate `["inventory"]`, `["products"]` and `["fulfillment"]`: the units move, and with them the availability the storefront shows
- All events also invalidate `["dashboard"]` and `["events"]`

**A frame is early; the read models are late.** The feed announces an event within a second of its commit. The lists the pages show are read models, and their projections read the event store on their own: usually a fraction of a second after the event is stored, and at the latest after the polling interval of five seconds plus up to one of jitter (Chapter 5). The frame and the projection run side by side, and either can be first. So a frame of an order can reach the browser while `GET /api/orders` still returns the list from before. Reading again on each frame is not enough.

So a change makes the page read more than once, and not more than a few times. `readAgainUntilSettled` in `src/lib/read-model-sync.ts` invalidates the affected keys at once and then at four set moments after the last change to each key, `RE_READ_AFTER_MS`: after 2 seconds (the saga is through, and a list that is not a projection, the saga list, has the change), after 7 (the latest a projection that missed the notification can be with the default polling: five seconds, one of jitter, and the second the frame took), and after 15 and 30 (a projection that is late: a poll that failed and is repeated, a paused container, a longer interval). The series ends there; nothing polls. Three rules keep the reads few:

- **A burst is answered by one read.** A change to a key within a second (`BURST_MS`) of the key's last read at once does not read again; it only restarts the series. Fifty frames in a row are one read of each list, not fifty.
- **A read joins a fetch that is already running.** The invalidation passes `{ cancelRefetch: false }`: TanStack Query's default for an invalidation is to drop the running fetch of a query that has data and start another, which would turn every frame that arrives during a read into a request of its own.
- **A page that was left asks for nothing.** An invalidation fetches a query only while a component shows it and marks it stale otherwise, so the re-reads that fall after a navigation cost no request and the list is fresh when the page is opened again. A role switch drops the waiting re-reads (`cancelPendingReReads`) together with the cache.

The SSE provider calls `readAgainUntilSettled` for every frame and, with every key, when the feed is back after a disconnect; every mutation calls it when the backend has answered its command, which also covers a browser whose feed is disconnected. `tests/e2e/read-model-sync.spec.ts` counts the requests: one for a burst of fifty frames and three within eight seconds of it, and a row that reaches the read model ten seconds late appears without another event.

The result is that placing an order in one browser tab refreshes the order list in that tab and in every other one within a few seconds — no reload, no polling loop, no manual refetch. Every page that uses TanStack Query is kept in sync as long as the SSE connection is open.

When the connection drops, the provider reconnects using exponential backoff. The delay starts at one second and doubles on each failure, capping at thirty seconds. The retry counter resets to zero when the connection reopens successfully. The feed does not send what was stored while the page was away, so when the connection is back the provider calls `readAgainUntilSettled` with the root of every query key: each visible list is read again with the session's headers and re-read while the read models settle, and the others are stale for their next use.

### Role Provider — `src/providers/role-provider.tsx`

`RoleProvider` owns the concept of "who is currently using the app." It exposes three roles — `GUEST`, `CUSTOMER`, and `ADMIN` — selectable from a role switcher at the bottom of the sidebar.

The role and the selected customer live in the browser's `localStorage`, so the selection survives a page refresh. The server that renders a page first cannot see `localStorage`, and a component that read it in a `useState` initialiser would render one tree on the server (a `GUEST`) and another in the browser's first render (the saved role): React reports that as a hydration error and builds the page again. The provider reads the two values with `useSyncExternalStore` instead, React's hook for a value that lives outside React. Its third argument is the snapshot for the server and for the hydration, a `GUEST`; right after the hydration React renders again with the browser's snapshot. `tests/e2e/hydration.spec.ts` loads two pages as each role and expects no hydration error in the console.

When the role changes, three things happen in sequence:

1. `localStorage` is updated and the provider's subscribers are told, which is what makes React render with the new role.
2. `setApiAuth(role, userId)` is called to update the API layer's headers immediately.
3. `queryClient.resetQueries()` is called with no filter, which drops the entire cache and refetches what is on screen. What the backend returns depends on the identity — a `CUSTOMER` gets their own orders, an `ADMIN` everyone's, a `GUEST` a `403` — so nothing one identity loaded is shown under the next one.

The provider also tracks the `userId` the API layer sends, chosen per role by `userIdForRole` in `src/lib/identity.ts`: `admin-1` for `ADMIN`, none for `GUEST`, and for `CUSTOMER` the selected customer, `cust-alice` by default. For `CUSTOMER` a second selector at the bottom of the sidebar lets you switch between Alice and Bob, which shows the per-customer views on the Orders and Customers pages. The backend enforces those views (Chapter 9): as Alice the browser is sent Alice's record and Alice's orders and nothing else. The two names in the selector are the demo's seeded customers, `cust-alice` and `cust-bob` (`SeedDataRunner`), kept as a constant in the provider — the selector needs identities to offer and gets them without asking the backend for a customer list, which a customer would not be given. `tests/e2e/identity-headers.spec.ts` pins the headers each role sends.

The provider exposes a `hasPermission(permission: string): boolean` function that delegates to a `permissions.ts` module. This is the source of truth used by `PermissionGate` to decide whether to render an action or block it.

### Permission Gate — `src/components/domain/permission-gate.tsx`

`PermissionGate` is a wrapper component that takes a `permission` string. The permission identifiers are `UPPER_SNAKE_CASE` strings defined in `src/lib/permissions.ts`: `ADMIN` grants `PRODUCT_MANAGE`, `INVENTORY_MANAGE`, `CUSTOMER_MANAGE`, `ORDER_PLACE`, `ORDER_CANCEL`, `ORDER_SHIP`, `ORDER_DELIVER`, `AUDIT_VIEW`, `EVENT_HISTORY_VIEW`, `FULFILLMENT_VIEW`, `OWN_DATA_VIEW`, and `ADMIN_PANEL`; `CUSTOMER` grants `ORDER_PLACE`, `ORDER_CANCEL`, `PROFILE_MANAGE`, `OWN_DATA_VIEW`, and `FULFILLMENT_VIEW`; `GUEST` grants nothing. The table mirrors what the backend decides, so that a page can say what it requires instead of sending a request that would be answered `403`: `OWN_DATA_VIEW` stands for "has an identity", the condition of every customer and order read. If the current role has the requested permission, it renders its children unchanged. If not, it renders the children inside a dimmed wrapper (50% opacity, `cursor-not-allowed`) that intercepts all click events to show a toast: *"This action requires the `<role>` role."* — where `<role>` is whichever role grants the permission (`CUSTOMER` for what a customer may do too, like `ORDER_PLACE`, otherwise `ADMIN`), computed by `requiredRoleFor(permission)`. A small `Shield` icon from Lucide appears in the top-right corner of the blocked element as a visual cue, and a tooltip reads "Requires `<role>` role".

This design means that button components never need to know about roles. A `<Button onClick={handleDelete}>Delete</Button>` becomes `<PermissionGate permission="PRODUCT_MANAGE"><Button onClick={handleDelete}>Delete</Button></PermissionGate>`. The gate handles both the visual feedback and the click interception; the inner button never fires its handler when blocked.

A whole page that a role may not read uses the gate's sibling, `AccessRestricted` (`src/components/domain/access-restricted.tsx`): an "Access Restricted" screen with one line saying which role the page requires. A page in that state sends no request — its queries take an `enabled` flag (`useOrders(customerId, enabled)`, `useCustomers(enabled)`, `useSagaList(limit, enabled)`, `useAuditLog(limit, enabled)`), and the page passes `false`.

---

## Guided Tour of the Ten Pages

### Dashboard

The dashboard is the landing page at `/`. It displays four stat cards — **Products**, **Orders**, **Customers**, and **Live Events**. There is no dedicated `/api/dashboard` endpoint: the page derives every value client-side. The Products and Customers cards read `products.length` and `customers.length` from the existing `useProducts()` and `useCustomers()` queries, with the subtitles "N available" (the products that can be ordered now: in stock or low in stock, not out of stock and not discontinued) and "N active" computed from the same arrays. The Orders card reads one page of `GET /api/orders` with five orders (`useFirstOrders(5)`, `?page=0&size=5`): its value is the page's `total`, the subtitle says whose orders those are ("Every customer's orders" for an `ADMIN`, "Your own orders" for a `CUSTOMER`), and the five rows, the newest (the list is newest first, Chapter 8), are the ones the Recent Orders card lists. The fourth card, titled **Live Events** with the subtitle "Since this page opened", shows `useSSE().recentEvents.length` — the count of the frames received since the page connected, capped at 50. It starts at zero: the feed sends what happens while the page is open, not what happened before.

The **Orders** and **Customers** cards follow the role, as the two lists behind them do (Chapter 9). An `ADMIN` counts every order and every customer. A `CUSTOMER` counts their own orders ("Your own orders") and sees "Your own record" on the Customers card. A `GUEST` has no identity, so the page sends neither request and both cards show "—" with "Requires CUSTOMER or ADMIN role"; the Recent Orders panel says the same. Products and the live feed are open to everyone.

Below the stat cards are two panels: a **Recent Orders** table (the five newest orders, the first page of five of `GET /api/orders`) and a **Live Event Feed**. The feed reads from `useSSE().recentEvents`, so it updates in real time without any polling. Each entry shows the event type, the aggregate type, and the timestamp; the feed names no stream. The panel is empty until the first event after the page connected and then holds the most recent 50.

### Products

The Products page (`/products`) is the storefront. It lists every product with its category, its price and an availability badge — **In stock**, **Low stock**, **Out of stock** or **Discontinued** — and an **Order** button. It shows no unit counts: the badge is all a shopper sees of the stock, and the page is the same for every role, with no row menu and no Add Product button. The badge comes from the `availability` of `GET /api/products`, which carries no count either (`IN_STOCK`, `LOW_STOCK` below ten units, `OUT_OF_STOCK`, `DISCONTINUED`, Chapter 13, Step 1b). **Order** opens the Place Order dialog of the Orders page with the row's product selected, and the customer too when the role is `CUSTOMER`. It is gated by `ORDER_PLACE`, so a `GUEST` gets the toast that says the action needs the `CUSTOMER` role, and it is disabled for a product that is out of stock or discontinued. The Place Order dialog on the Orders page still lists the products that are out of stock, marked "· out of stock" or "· low stock", so an order for one of them can be placed and shown being cancelled (see Orders).

### Admin → Catalog

The Catalog page (`/admin/catalog`) is where the catalogue is written. It lists each product's name and id, category, price and status (`AVAILABLE` or `DISCONTINUED`), and no stock: the page says the stock is kept in Admin → Inventory. The catalogue is public, so every role can open the page; its actions sit behind `PRODUCT_MANAGE`, an `ADMIN`'s, and as a `GUEST` or `CUSTOMER` they are visible but dimmed and blocked by `PermissionGate`, which shows the toast without dispatching any command.

- **Add Product** — opens a dialog that `POST`s `{ productId, name, description, category, price }` to `/api/products`, with a `productId` the page generates (`prod-` and eight hex digits) and the price as a plain USD amount. The product has no stock, so the dialog has an optional **Opening stock** field, and says that the catalogue holds no stock: an opening stock above zero is a second command, a `ReceiveShipment` for the new id sent to `/api/inventory/{id}/receive` once the product exists. While the two steps run, the dialog lists them ("Step 1: create the product", "Step 2: receive the opening stock into the inventory") and cannot be closed. The toasts say what happened: "Product created: prod-…" after the first step and "Opening stock received: N units of prod-…" after the second. The field takes a whole number of units, zero or more; anything else shows a message under the field and sends nothing.
- If step 2 does not succeed, the product exists, so the dialog closes and the toast says what the page knows of the shipment. A `4xx` refused it for good: "was created, but its opening stock of N was not received", and the way on is Receive Shipment in Admin → Inventory. A `503 QUEUED_FOR_REPLAY` says the shipment is queued for a replay and its outcome is not known yet; no answer says the stock may have been received; a `503` refusal that wrote nothing says the backend refused it for now. In these three cases the shipment is held under its `Idempotency-Key`, and the Receive Shipment dialog of Admin → Inventory opens on it and sends it again under the same key, so it is received once.
- When Create itself gets no answer (or a `5xx`), the dialog keeps the product id: the next Create, after edits or after closing and opening the dialog, sends the same id, and a note says the product may exist. If the first attempt was applied, the backend's `400 Product already exists` counts as step 1 done and step 2 runs ("Product created: prod-… (the earlier Create was applied)"). The id is kept while the page stays open; a reload forgets it.
- **Update Price** — opens a dialog that `PUT`s `{ price }`, a plain USD amount, to `/api/products/{id}/price`
- **Discontinue** — `POST`s to `/api/products/{id}/discontinue`

### Admin → Inventory

The Inventory page (`/admin/inventory`) is the one place the stock is read and changed: it is the inventory aggregate of Chapter 11, the one the fulfillment saga reserves from. It is for the `ADMIN` role (`INVENTORY_MANAGE`): any other role sees "Access Restricted — Requires ADMIN role to view the inventory." and the page sends no request. For an `ADMIN` it lists every product, including those with no units yet, from `GET /api/inventory`: the units **Available** to order, the units **Reserved** for orders not yet shipped, and the units **Committed** to shipped orders. The table follows the live feed (see the SSE Provider above): a shipment, an adjustment, a reservation, a release, a refused reservation or a shipped order moves its row within a moment, and a new product appears with zeros. Each row has a menu with two actions:

- **Receive Shipment** — opens a dialog that `POST`s `{ quantity }` to `/api/inventory/{id}/receive`. The quantity is a whole number above zero. A product with no units is ordered only once a shipment for it is received; without one the saga cancels the order (see Orders).
- **Adjust** — opens a dialog that `POST`s `{ quantityChange, reason }` to `/api/inventory/{id}/adjust`. `quantityChange` is a whole number, negative to remove; the reason is required. Reserved and committed units are not touched. The backend refuses a change of zero, a blank reason and a change that would leave fewer than zero available units, and the dialog shows its message, such as `400 Insufficient stock for prod-widget: available=10, change=-500`.

Both actions hold one `Idempotency-Key` per intended change. The key belongs to the change the admin means, not to the dialog (Chapter 14, Step 3b): `lib/pending-operations.ts` mints one (`newIdempotencyKey()` in `lib/ids.ts`, a random UUID) when an amount is first sent, and holds it, per product, until the backend's answer is final — a `2xx` applied the change, a `4xx` refused it. The page sends the request again on its own, with the same key, only where waiting helps: up to twice when no answer arrives or the answer is another `5xx`, after one second and then two; once after a `503` refusal — one of the five of Chapter 12, Step 2b, which wrote nothing — after the answer's `Retry-After`, at least one second. A `503 QUEUED_FOR_REPLAY` is not sent again: the backend holds the change and replays it on its schedule, and every attempt the page added would be one more failure for the command bus's circuit breaker, answered from the one entry the queue keeps for the key. A change still held is the dialog's when it is opened again: the amount is filled in, and a notice says what the page knows of it — queued for a replay whose outcome shows in the admin dead-letter list, without an answer so that it may have been applied, or refused before the backend wrote anything. Sending the same amount again — after closing and opening the dialog — sends the same key, so the backend applies the change once, also when its replay of the first request comes first. A different amount is a new change with a key of its own, and so is the same amount after **Start a new change**. A `QUEUED_FOR_REPLAY` answer closes the dialog with a notice instead of an error. The held changes are kept in the tab's `sessionStorage`: a reload of the page keeps them, so the change queued a minute before the reload goes out under its key, and a new tab starts without them. An adjustment keeps the reason it was first sent with: the dialog opens on a held adjustment with the reason filled in, and when the reason is edited while the amount stays the same, a note says that the held adjustment keeps its original reason, because the backend records the first request's, and the edited reason is not sent. A different amount is a new adjustment and uses the reason typed.

### Orders

The Orders page (`/orders`) shows a table of orders. Expanding a row reveals the order lines (product ID, quantity, and unit price). A status badge in the collapsed row shows the current order state, and a second badge beside it the status of the order's payment (`paymentStatus` of `OrderView`: `PENDING`, `CAPTURED`, `REFUNDED`, `VOIDED` or `FAILED`; none until the payment is initiated). A cancelled order shows its reason under the badges (`reason` of `OrderView`): the customer's or the admin's words, or the business reason the saga cancelled it for. An order for more units than the inventory has available ends this way: the inventory records `StockReservationRefused`, the saga cancels the order with "Insufficient stock for <product>: requested N" (the units the customer asked for, never the count the inventory holds), and the saga ends `FAILED` (Fulfillment page), not `COMPENSATED`: the cancellation that follows a refused line closes the saga as failed. The table shows each order's id and its customer's id in full. The lifecycle buttons — **Ship**, **Deliver**, **Cancel** — appear only for the transitions that are valid in the current state; the backend enforces the same rules, but the UI mirrors them to avoid showing buttons that would immediately fail. There is no **Confirm** button: the fulfillment saga confirms an order within seconds of its placement, and nobody confirms one by hand (Chapter 8). **Ship** shows on a `CONFIRMED` order, **Deliver** on a `SHIPPED` one. **Cancel** shows on a `CREATED` and on a `CONFIRMED` order and opens a dialog with an optional reason: `POST /api/orders/{id}/cancel` reads the reason from a JSON body and answers `400` to a request without one, so the dialog always sends `{ reason }`. Every cancel releases the order's stock and voids or refunds its payment: the order cancellation process manager undoes each cancellation (Chapter 11, Step 5c), whether the saga confirmed the order or not. The dialog says so before the customer decides — "Cancelling releases the order's stock and voids or refunds its payment in full." — and `writes.live.spec.ts` asserts it for a confirmed order: after the cancel the row's payment badge reads `REFUNDED`, the order's stream ends with `OrderCancelled`, the payment's with `PaymentRefunded`, and the inventory holds a `StockReleased` for the order. Without the button on `CONFIRMED` orders the page could not cancel at all, since the saga confirms an order within seconds of its placement. **Cancel** is gated by `ORDER_CANCEL`, which a `CUSTOMER` and an `ADMIN` hold, as on the backend: the order's customer or an `ADMIN`. **Ship** and **Deliver** are an `ADMIN`'s.

Whose orders the table holds is the backend's answer (Chapter 9). An `ADMIN` gets every order, and `?customerId=` in the address narrows the list to one customer — the link a row of the Customers page follows. A `CUSTOMER` gets their own orders: the page sends `GET /api/orders` without a filter, whatever the address says, and the backend returns the orders of the `X-User-Id` it was sent; the subtitle reads "N total for cust-alice (your own orders)". The list comes a page at a time, newest first (Chapter 8): `useOrders` is a TanStack Query `useInfiniteQuery` that asks for `?page=0&size=20` first, and while the last page says `hasNext`, a **Load more** button under the table asks for the next page and adds its rows; the subtitle then also says how many of the total are shown ("45 total, 20 shown"), the total read from the last page. An order placed while the pages are read moves the later orders down by one, so the next page can start with the order the last one ended with: the table shows each order once. A read again after an event or a command reads every page loaded so far. Switching to Alice or Bob in the role switcher reloads the list. A `GUEST` sees "Access Restricted — Requires CUSTOMER or ADMIN role to view orders." and the page sends no request. **Place Order** is for a `CUSTOMER` and an `ADMIN` (`ORDER_PLACE`). The dialog sends what `PlaceOrderRequest` reads: an `orderId` the page generates (`order-` and eight hex digits), the `customerId`, and for each product the `productId` and the `quantity`, the lines of one product merged into one; the backend sets the price from the catalogue. A quantity is a whole number above zero: "1e3", "1.5", zero or an empty field shows a message under the field and sends nothing. The toast shows the id ("Order placed: order-1a2b3c4d"), and the row appears a few seconds later, usually already `CONFIRMED` — the read model's delay described above. Its customer selector is filled from `GET /api/customers`. For a `CUSTOMER` that holds their own record and nothing else, the only customer the backend accepts an order from them for; for an `ADMIN` it holds every customer.

### Customers

The Customers page (`/customers`) shows what `GET /api/customers` returns for the current identity (Chapter 9): every registered customer for an `ADMIN`, the customer's own record for a `CUSTOMER` ("Your own record (cust-alice)"), and for a `GUEST` an "Access Restricted — Requires CUSTOMER or ADMIN role to view customers." screen without a request. The actions follow the backend's rule too — an `ADMIN`, or the customer themself. The table shows each customer's id next to the name. The **Register Customer** button is wrapped in `<PermissionGate permission="CUSTOMER_MANAGE">`, an `ADMIN`'s permission: its dialog `POST`s `{ customerId, name, email, address, phone }` with a `customerId` the page generates (`cust-` and eight hex digits), and the backend lets only an `ADMIN` register an id that is not the caller's own; a row's `⋯` actions dropdown is gated by `CUSTOMER_MANAGE` for an `ADMIN` and by `PROFILE_MANAGE` on the row of the customer who is looking at it, so a `CUSTOMER` can edit, export and erase their own record. The row actions are:

- **Edit Profile** — opens a dialog that `PUT`s to `/api/customers/{id}` (the `updateProfile` call in `api.ts`), which writes a `ProfileUpdated` event.
- **Export Data** — `POST`s to `/api/customers/{id}/export-data` (`@PostMapping("/{id}/export-data")` on `CustomerCommandController`), which writes a `DataExportRequested` event.
- **Forget (GDPR)** — `POST`s to `/api/customers/{id}/forget`, which writes a `CustomerForgotten` event, deletes the customer's encryption key and purges the read-model row — the exact behavior you implemented in Chapter 7. The backend lets the ADMIN persona, and the customer themself, through its ADMIN-or-the-customer-themself check (Chapter 9). If the erasure stops part-way the backend answers `500` and the dialog shows that error; sending the same request again finishes it (Chapter 7, Step 2) — from the dialog while it is open, or with `curl` once the projection has dropped the row from the table. The table row updates automatically when the SSE event invalidates the `["customers"]` cache.

### Fulfillment

The Fulfillment page (`/fulfillment`) has a page-level role guard, like Orders: a saga names the order, the customer and the payment of one purchase, so the backend serves the saga list as it serves orders — every saga to an `ADMIN`, the sagas of their own orders to a `CUSTOMER`, and `403` to a caller without an identity (Chapter 11). A `GUEST` has no `FULFILLMENT_VIEW` and sees "Access Restricted — Requires CUSTOMER or ADMIN role to view fulfillment sagas."; the page sends no request. For an `ADMIN` the page displays a `SagaCard` for each saga the list returns; for a `CUSTOMER` the same request, sent with their own `X-User-Id`, returns their own sagas only (the page asks for 50: for an `ADMIN` the 50 highest saga ids, for a `CUSTOMER` the sagas of their 50 newest orders, so fewer than 50 cards while an order's saga has no row yet), and the subtitle reads "Saga-based fulfillment status of your own orders". A card shows the saga id (`fulfillment-<orderId>`), the saga type and the status the list returns: the framework's `SagaStatus` (`STARTED`, `RUNNING`, `COMPLETED`, `COMPENSATING`, `COMPENSATED`, `FAILED` or `FAULTED`), not the domain's `OrderFulfillmentStatus`. Each card renders a three-step tracker — **Started → In Progress → Completed** — where steps before the current status show a green check, the current status shows a spinner (or a red ✗ when the saga is failed, faulted, compensating or compensated), and later steps are greyed out.

This page does **not** have a per-saga inject-failure button. Instead it has a single page-level **Inject Payment Failure** switch in the header, shown to a role with `ADMIN_PANEL` only — a `CUSTOMER` sees neither the switch nor a request for the flag behind it — that calls `useTogglePaymentFailure()` → `POST /api/admin/payment-failure/toggle`. The switch shows the backend's flag: both the toggle and `GET /api/admin/payment-failure` answer `{ "failureInjected": true | false }`, and the page reads that field. Flip it on and a warning banner appears; the next order then fails at the payment step, letting you watch the saga compensate in real time. (The backend's `POST /api/saga/fulfillments/{id}/inject-failure` route exists but is not wired into this page; despite the saga id in its path it flips the same shared flag, behind the same ADMIN check — Chapter 11.)

### Events

The Events page (`/events`) has two panels. The **top panel is the Live Feed**, powered by `useSSE().recentEvents`, and every role sees it. Each row shows the global offset, the event type, the aggregate type and the time — the feed names no stream and carries no payload, so there is nothing to expand and no id to read off it. A green pulse dot and "Connected"/"Disconnected" label confirm the SSE connection state.

The **bottom panel is the Historical Browser**, and it is for the `ADMIN` role: the backend returns each event with its payload decrypted and answers `403` to anyone else (Chapter 15). For a role without the `EVENT_HISTORY_VIEW` permission the panel shows "Requires ADMIN role to browse the event history." and sends no request (`useEvents` and `useStreamEvents` are disabled). For an `ADMIN` it reads from `GET /api/events?offset=0&limit=25`, with the role headers `apiFetch` adds to every call, and provides **Previous / Next** pagination in pages of 25. A **Filter by stream** search box above the table lets you switch to per-stream events: it takes `type:id` (for example `product:p-1`), splits the input at the first `:` and calls `GET /api/events/{aggregateType}/{aggregateId}` — useful for inspecting a single order or product. It shows the events the endpoint returns: the stream's whole history, from its first event (Chapter 15, Step 5). An input without `:` shows a hint and sends no request. Each row shows the global offset, stream ID, event type, timestamp, and a collapsible JSON payload viewer.

Because both panels read the same event store, a `InventoryAdjusted` event you trigger on Admin → Inventory appears in the Live Feed within about a second and, for an `ADMIN`, in the Historical Browser after the next `["events"]` cache invalidation — which that same frame triggers. That is how an `ADMIN` sees which stream a live event belongs to: the frame says "read again", and the history, asked with the `ADMIN`'s headers, answers with the stream and the payload.

### Audit

The Audit page (`/audit`) has a page-level role guard: when the current role lacks `AUDIT_VIEW` it renders an "Access Restricted" screen instead of the table and sends no request — the backend answers `403` to anyone but an `ADMIN` (Chapter 10). For an `ADMIN`, it fetches the audit log from `GET /api/audit/commands?limit=...` (`@GetMapping("/commands")` under `@RequestMapping("/api/audit")` on `AuditController`). Each entry records the command ID, command type, aggregate ID, user, timestamp, outcome, and event count (a row that a query wrote, such as a `ComplianceReportQuery` of Chapter 10, has no command ID and no aggregate ID, and the table shows a dash in both cells; the table keys its rows by the audit row's own `id`) — the rows `AuditCommandInterceptor` writes for commands and `AuditingQueryBus` writes for `@Auditable` queries in Chapter 10.

A **Show** selector at the top lets you choose how many entries to load (25, 50, or 100; the default is 25). There is no client-side report download — just the limit selector and the table.

### Admin

The Admin page (`/admin`) is a control panel for the operational features from Chapters 12, 13, and 14. Two sub-pages sit beside it in the sidebar, indented under Admin: Catalog and Inventory (above).

**Circuit breaker** — calls `GET /api/admin/circuit-breaker`, which returns both breaker states: `state` (the command-bus `CircuitBreakerCommandInterceptor`) and `paymentGateway` (the `PaymentGatewayCircuitBreaker` around the gateway call), each one of `CLOSED`, `OPEN`, or `HALF_OPEN`. The `["admin", ...]` query keys are not part of the SSE invalidation mapping and `useCircuitBreaker()` sets no `refetchInterval`, so the card is read when the page mounts and whenever a role change resets the whole cache — not on a fixed timer.

**Dead Letter Queue** — lists entries from `GET /api/admin/dead-letters`, the framework's `DeadLetterEntry` as JSON. Each row shows the command's name (`commandType`, the name the command bus stores the entry under, such as `AdjustInventory`) with the failure reason (`errorMessage`) under it, cut to one line with the full text as the cell's tooltip, and the time of the first attempt (`firstAttemptAt`). The table has a fixed layout, so it stays as wide as its card, which takes half the page on a large screen: long names and times wrap, and the Retry button stays in view. A **Retry** button calls `POST /api/admin/dead-letters/{commandId}/retry` with the entry's `commandId`, which re-dispatches the dead-lettered command through the bus via `DeadLetterRetryRunner.retry(...)` (discarding the entry on success) — the feature you built in Chapter 14. The card handles each answer of the endpoint:

- `200` (`REPLAYED`) — a toast says the entry was replayed, and the list is read again.
- `409` (`NOT_DEDUPLICATED`, `STALE_REPLAY_BLOCKED`) — the backend did not replay the entry, because it cannot tell a replay from a second execution: the command ran without an idempotency key, or its key may be gone from the inbox. A dialog shows the backend's reason and asks the admin to check the command's effect — for an inventory adjustment, whether the product's available units changed (Admin → Inventory). **The effect is absent: replay** sends the request again with `?force=true`; **The effect is present: discard** sends `DELETE /api/admin/dead-letters/{commandId}`, which removes the entry without running its command. The backend records either decision in the audit log under the admin's id (`DLQ_FORCED_REPLAY`, `DLQ_DISCARDED`) before it acts on it. While one of the two requests is on its way, both buttons are disabled, so a double click sends one. Closing the dialog sends nothing.
- `503` (`ADMISSION_REFUSED`) — a toast says the backend is busy and to try again in a few seconds.
- `503` (`READER_BEHIND`) — a toast says that this backend reads the command's events at an older schema version than they were stored with — a backend still on the previous release during a rolling deployment — and that the entry keeps its attempt count and is replayed again after its backoff, once an upgraded backend runs it.
- `503` (`UNKNOWN_COMMAND_TYPE`) — a toast says that no command of this backend's release answers to the entry's command name — an entry a newer release stored, or one of a command class renamed without keeping its stored name (Chapter 14, Step 3c) — and that the entry keeps its attempt count and is replayed again after its backoff, once a release that knows the name runs it.
- `503` (`NOT_COUNTED`) — a toast shows the backend's message: the replay ended for a cause outside the command, such as an open circuit breaker or a key store that did not answer, no attempt was counted, and the entry can be replayed once the cause is over (Chapter 14, Step 5).
- `422` (`NOT_ROUTED`) — a toast says that no decider of this backend's command bus handles the entry's command, and that the dead-letter runner of the command bus that dead-lettered it replays it: a retry here does not run it. The demo's apps have one command bus each and never answer this; the card handles it for an application with two.
- `404` (on the retry or the discard) — a toast says the entry is gone (replayed on the schedule, or removed), and the list is read again.

`retryDeadLetter(commandId, force)` and `discardDeadLetter(commandId)` in `lib/api.ts` send the requests; a refusal arrives as an `ApiError` whose `status` picks the branch and whose `detail` is the backend's reason.

**Outbox** — lists the `PENDING` outbox entries from `GET /api/admin/outbox` (a read-only `findByStatus(PENDING)`, so refreshing the page never stalls delivery — Chapter 14). Each entry shows the entry `id`, the event type (`payloadType`, e.g. `OrderConfirmed`), and the `createdAt` timestamp — the transactional outbox from Chapter 13. The page does not list `FAILED` entries; resolve those with the replay and skip endpoints from Chapter 14.

**System Health** — calls `GET /api/admin/health` and shows its `status`, `UP` while the backend answers. It is the one health answer the three apps share, it is open to every caller, and it lies under `/api`, the path the backend's CORS mapping (`CorsConfig`) allows the browser to call from `http://localhost:3000`. The detailed health of Chapter 15 — `GET /actuator/health` with the `streamRune` component, the event store's offset and timestamp — is the Spring app's alone and outside that mapping; read it with `curl`.

**Payment failure toggle** — a single switch backed by `GET /api/admin/payment-failure` and `POST /api/admin/payment-failure/toggle`, both of which answer `{ "failureInjected": … }`; the switch shows that field. Flipping it on causes the next payment saga to fail, which lets you trigger the compensation path without mocking anything. Flip it on, place an order on the Orders page, then watch the Fulfillment page to see the saga compensate.

Non-`ADMIN` roles see all cards rendered read-only (dimmed at 50% opacity, all action buttons disabled) and empty: the admin endpoints answer `403` to everyone but an `ADMIN` (Chapters 12 and 14), so for those roles the cards' queries are disabled and no request is sent.

---

## What We Learned

**Frontend-backend integration without a BFF.** The frontend calls the same REST endpoints used by `curl` in the backend chapters. The `X-User-Role` and `X-User-Id` headers carry the identity context that the `AnnotationAuthorizationInterceptor` enforces. There is no session, no JWT, no cookie — just headers, which makes it trivial to test endpoints directly without a running frontend. That convenience is the demo's shortcut, not a pattern: the backend believes those headers only because it runs in the trusted-gateway mode with a header-based role resolver (Chapter 9), and a real deployment puts authentication in front of it.

**SSE in React.** A single `EventSource` at the application root — not one per component — avoids the thundering-herd problem where twenty components each open their own SSE connection. The `SSEProvider` distributes events to any component via `useSSE()`, and the TanStack Query cache invalidation means components that do not subscribe to `useSSE()` directly still get updated automatically when relevant events arrive.

**Role-based UI without conditional rendering everywhere.** `PermissionGate` centralises the role check to a single component. Pages do not contain `if (role === "ADMIN")` guards scattered through JSX. The result is that a role change in the sidebar immediately reflects across every page because the `RoleProvider` resets the entire query cache, and `PermissionGate` re-evaluates on every render with the current role.

**Real-time updates as a side effect of event sourcing.** The backend's event store is the source of truth. Every mutation dispatches a command that appends one or more events. Those events flow through the SSE endpoint to the frontend. The frontend invalidates its cache on receipt. The combination means the UI is eventually consistent with the event store within the SSE polling interval — typically one second or less — without any dedicated WebSocket infrastructure or push mechanism beyond the standard `EventSource` API.

---

## Next Up

Let's put it all together and run the complete demo end-to-end.
