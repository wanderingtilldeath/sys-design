# Design BookMyShow (HLD + LLD)

Movie ticket booking. Browsing is easy and read-heavy; the hard part is that **thousands of people want the same few seats at the same second**, and a seat must be sold **exactly once**. Everything else (payments, expiry, refunds, search, spikes) is built around that one rule.

## 1. Requirements and scope

| | Details |
| --- | --- |
| **Functional** | Browse and search movies, theatres and shows by city and date. See the seat map with live availability. Select seats, **hold them for 10 minutes**, pay, get the ticket (QR). Cancel with a refund by policy. Theatre admins manage screens and shows; super admins manage movies and users. |
| **Non-functional** | **No double booking** (strong consistency for seats). Browsing is fast and always up (eventual consistency is fine). Survive release-day spikes. Payment retries are safe. Secure access (RBAC). |
| **Out of scope** (say it aloud) | Recommendations, reviews, food ordering, coupons engine, seat-layout editor UI. |
| **Numbers** | 50M users, **1M bookings per day** (about 12 per second), peak 100x = **about 1,200 per second**. Reads are 100x writes, so the seat map is read at 100k+ per second on a big release. One show has 200 to 1,000 seats; a hit show has everyone chasing the same 50 good seats. Data is small (about 1 GB per day), so **concurrency, not storage, is the problem**. |

---

# PART A: HLD

## 2. Entities and relationships

```mermaid
erDiagram
  CITY ||--o{ THEATRE : has
  THEATRE ||--o{ SCREEN : has
  SCREEN ||--o{ SEAT : has
  MOVIE ||--o{ SHOW : "played as"
  SCREEN ||--o{ SHOW : hosts
  SHOW ||--o{ SHOW_SEAT : "has per-show seats"
  SEAT ||--o{ SHOW_SEAT : "instance of"
  USER ||--o{ BOOKING : makes
  SHOW ||--o{ BOOKING : "booked for"
  BOOKING ||--o{ SHOW_SEAT : holds
  BOOKING ||--o{ PAYMENT : "paid by"
  PAYMENT ||--o{ REFUND : "may have"
  BOOKING ||--o{ OUTBOX_EVENT : emits
  USER ||--o{ USER_ROLE : has
  ROLE ||--o{ USER_ROLE : "given via"
  ROLE ||--o{ ROLE_PERMISSION : grants
  PERMISSION ||--o{ ROLE_PERMISSION : "granted via"
```

| Entity | Key fields | Notes |
| --- | --- | --- |
| **user** | id, name, email (unique), phone (unique), password_hash, status | Passwords hashed (bcrypt or argon2). OTP login optional. |
| **user_role** | user_id, role_id, **scope_theatre_id** (nullable) | The scope lets a theatre admin manage only their own theatre. |
| **city** | id, name, state | Tiny, cached. |
| **theatre** | id, city_id, name, address, lat, long, owner_id | |
| **screen** | id, theatre_id, name, format (2D / IMAX), total_seats | |
| **seat** | id, screen_id, row_label, seat_no, type (SILVER / GOLD / PREMIUM) | The physical chair. Never changes. Unique (screen_id, row_label, seat_no). |
| **movie** | id, title, language, genres, duration, certificate, release_date, status | Searchable in Elasticsearch. |
| **show** | id, movie_id, screen_id, **city_id** (denormalised), start_time, end_time, language, base_price_cents, status | Shows on one screen must not overlap. |
| **show_seat** | PK (show_id, seat_id), **status** (AVAILABLE / LOCKED / BOOKED), price_cents, booking_id, locked_until | **The most important table.** One row per seat per show, created with the show. All concurrency happens on these rows. |
| **booking** | id, user_id, show_id, status (PENDING / CONFIRMED / CANCELLED / EXPIRED), amount_cents, expires_at, idempotency_key (unique) | Its seats are the `show_seat` rows carrying this booking_id. |
| **payment** | id, booking_id, amount_cents, status (INITIATED / SUCCESS / FAILED / REFUNDED), gateway_txn_id (unique), idempotency_key | Never store card details, only gateway tokens. |
| **refund** | id, payment_id, amount_cents, reason, status | Policy-driven (section 6). |
| **outbox_event** | id, aggregate_id, type, payload, published_at | Written in the same transaction as the booking change; a relay publishes to Kafka. |
| **audit_log** | actor, action, entity, entity_id, time | Every admin and refund action. |

`seat` is the physical chair (fixed). `show_seat` is that chair for **one specific show** (its status changes). Mixing these up is the most common mistake.

**Seat lifecycle:**

```mermaid
stateDiagram-v2
  direction LR
  [*] --> AVAILABLE
  AVAILABLE --> LOCKED : user holds seat
  LOCKED --> BOOKED : payment success
  LOCKED --> AVAILABLE : hold expired or payment failed
  BOOKED --> AVAILABLE : booking cancelled
```

**Booking lifecycle** (`EXPIRED to CONFIRMED` is the late-payment case, section 6):

```mermaid
stateDiagram-v2
  direction LR
  [*] --> PENDING
  PENDING --> CONFIRMED : payment success
  PENDING --> EXPIRED : hold ran out
  PENDING --> CANCELLED : payment failed
  EXPIRED --> CONFIRMED : late payment and seats still free
  CONFIRMED --> CANCELLED : user cancels
```

## 3. Architecture

```mermaid
flowchart LR
  C["Client"] --> CDN["CDN - posters, static files"]
  C --> WR["Waiting room - release-day queue"]
  WR --> GW["API Gateway - JWT, RBAC, rate limit"]
  C -.->|WebSocket| SM["Seat-map service"]
  GW --> U["User and Auth Service"]
  GW --> CAT["Catalog Service - movies, theatres, shows"]
  GW --> S["Search Service"]
  GW --> B["Booking Service"]
  U --> UDB[("User DB")]
  CAT --> CDB[("Catalog DB - primary plus replicas")]
  CDB -.->|CDC| ES[("Elasticsearch")]
  S --> ES
  B --> R[("Redis cluster - cache, seat map, rate limits")]
  B --> BDB[("Booking DB - sharded by show_id")]
  B --> P["Payment Service"]
  P --> PG["Payment Gateway"]
  PG -.->|webhook| P
  BDB -.->|outbox relay| K[["Kafka"]]
  P --> K
  K --> N["Notification Service - email, SMS, push"]
  K --> TK["Ticket service - QR"]
  R -.->|pub/sub| SM
```

| Component | Job | Why |
| --- | --- | --- |
| CDN | Posters, trailers, static assets | Takes most bandwidth off our servers. |
| Waiting room | On big releases, lets users in at a steady rate | Protects booking from a stampede (section 7). |
| API Gateway + LB | Verify JWT, check role, rate limit, route | One place for security and limits (see the rate-limiter problem). |
| Catalog Service | Movies, theatres, shows. Admin writes go here with RBAC. | Read-heavy and small: cache plus replicas, no sharding. |
| Search Service | Search by name, genre, language, city | Elasticsearch handles text search and autocomplete. |
| Booking Service | Seat hold, booking, cancel | The core. Needs ACID transactions. |
| Seat-map Service | Pushes live seat changes to viewers over WebSocket | Reads are 100x writes; push beats polling. |
| Payment Service | Gateway calls, webhooks, refunds | Isolated: critical and slow. |
| Kafka + Notification + Ticket | Async: confirmation message, QR ticket, analytics | Slow work never blocks booking (see the notification problem). |
| SQL (Postgres or MySQL) | Source of truth for bookings | Transactions, row locks, constraints, unique indexes. |

## 4. Key APIs

| API | Who | Notes |
| --- | --- | --- |
| `GET /movies?city=&date=` | Anyone | Cached |
| `GET /movies/{id}/shows?city=&date=` | Anyone | Cached |
| `GET /shows/{id}/seats` | Anyone | Seat map from Redis, slightly stale is fine |
| `WS /shows/{id}/seats/stream` | Anyone | Live seat status changes |
| `GET /shows/{id}/best-seats?count=3` | Anyone | Suggests contiguous seats |
| `POST /bookings` {showId, seatIds}, header Idempotency-Key | Customer | Holds seats, returns bookingId and `expiresAt` |
| `POST /payments` {bookingId, method}, header Idempotency-Key | Customer | Starts payment, extends the hold slightly |
| `POST /payments/webhook` | Gateway only | Signature verified, event deduped |
| `GET /bookings/{id}`, `GET /me/bookings` | Customer (own) | Client polls for payment status |
| `DELETE /bookings/{id}` | Customer (own), Support | Cancel and refund by policy |
| `POST /admin/shows`, `/admin/movies` | Theatre Admin, Super Admin | RBAC scoped |

## 5. Core flow and the double-booking fix

1. **View:** the seat map comes from Redis (view only; it can be a few seconds stale).
2. **Hold:** the user picks seats and clicks Book. The Booking Service tries to **lock all chosen seats in one atomic step** for 10 minutes. If any seat is taken, **fail the whole request** (no half-booking).
3. **Pending booking:** create the booking as PENDING with `expires_at`, return it with a countdown (the server owns the clock; the UI timer is only a display).
4. **Pay:** user pays. On success, one transaction sets seats BOOKED, booking CONFIRMED, payment SUCCESS and inserts an outbox row.
5. **Fail or time out:** a background job frees seats whose `locked_until` has passed and marks the booking EXPIRED.

**The atomic lock** (one transaction):

```sql
UPDATE show_seat
SET status = 'LOCKED', booking_id = :booking, locked_until = NOW() + INTERVAL '10 minutes'
WHERE show_id = :show AND seat_id IN (:seats)
  AND (status = 'AVAILABLE' OR (status = 'LOCKED' AND locked_until < NOW()));
-- rows_affected != number of seats  ->  ROLLBACK (someone else won, nothing is held)
-- otherwise                         ->  COMMIT
```

The database lets only one transaction win on the same rows. The `locked_until < NOW()` clause makes **expiry lazy**: a stale hold is simply treated as free, so correctness never depends on the cleanup job running on time.

| Option | Verdict |
| --- | --- |
| **Atomic conditional UPDATE** | Recommended: simple, fast, one statement, no explicit lock |
| `SELECT ... ORDER BY seat_id FOR UPDATE NOWAIT`, then update | Safe and **deadlock-free** because rows are locked in a fixed order and never waited on. Use when you need to read first. |
| `SELECT ... FOR UPDATE` (waiting) | Correct but requests queue on the same rows, so slow on a blockbuster |
| Optimistic (version column) | Good when conflicts are rare. Not on a hit show: most attempts lose and retry. |
| Redis `SET seat:{show}:{seat} NX EX 600` | A fast front door: losers are rejected without touching the DB. **The DB must still confirm.** |
| One queue per show (Kafka partition by show_id, one consumer) | Removes contention entirely at the cost of latency. Only for the hottest shows. |

**Multi-seat deadlock:** user A locks [B3, B4] while user B locks [B4, B3]. If each locks its first seat and waits for the second, they deadlock. Two fixes, both used in the code: **lock in a fixed order** (sorted seat ids) and **never wait** (`tryLock` returns false at once; undo what you took). Result: one wins, the other fails cleanly, nobody holds half.

**Hold during payment:** when payment starts, extend the hold by about 2 minutes so it cannot expire mid-payment. Without this, a user who pays at minute 9 loses the seat at minute 10.

**Seat map freshness:** Redis hash `seatmap:{showId}` (seat to status), updated after each committed change through a pub/sub event. The Seat-map service pushes diffs to everyone viewing that show. **Always re-check in the DB at lock time**, since the cache is only a hint.

**Creating a show:** insert the show, then generate its `show_seat` rows (one per physical seat) in the same transaction. Prevent overlapping shows on one screen with a database constraint (Postgres: `EXCLUDE USING gist (screen_id WITH =, tstzrange(start_time, end_time) WITH &&)`), not just application code.

**Best seats together:** for "3 seats together", scan each row for runs of 3 adjacent AVAILABLE seats and pick the run nearest the middle of the hall (the LLD has the algorithm). It is a read-only suggestion; the lock still decides.

## 6. Payments

1. **Create:** `POST /payments` with an `Idempotency-Key`. Insert payment INITIATED, create an order at the gateway, return the checkout token. The same key returns the same payment, so **no double charge** (and a unique index enforces it).
2. **Pay:** the user pays on the gateway page or SDK. We never see or store card data, which keeps PCI scope small.
3. **Confirm:** the gateway calls our webhook. We **verify its signature**, then in **one transaction** set payment SUCCESS, booking CONFIRMED, seats BOOKED and insert an **outbox** row. A relay publishes it to Kafka, so the ticket and message are never lost or sent twice. We do not trust the browser redirect; the client polls `GET /bookings/{id}`.
4. **Duplicate webhooks** are ignored by event id and the unique `gateway_txn_id`.
5. **Payment succeeded after the hold expired (late payment):** try to confirm anyway. The confirm statement succeeds only if each seat is still ours or has become AVAILABLE; if so the booking goes `EXPIRED to CONFIRMED`. If another user took a seat, **auto-refund** and tell the user.

```sql
UPDATE show_seat SET status = 'BOOKED', booking_id = :booking, locked_until = NULL
WHERE show_id = :show AND seat_id IN (:seats)
  AND ((status = 'LOCKED' AND booking_id = :booking) OR status = 'AVAILABLE');
-- rows_affected = seat count -> COMMIT (booking CONFIRMED, payment SUCCESS, outbox row)
-- otherwise                  -> ROLLBACK, auto-refund
```
6. **Payment failed:** payment FAILED, seats released, booking CANCELLED.
7. **Reconciliation job:** payments stuck in INITIATED for more than N minutes are checked against the gateway status API and fixed (covers lost webhooks).
8. **Cancel and refund:** only the owner (or Support) may cancel a CONFIRMED booking. Policy: **100% if 24 hours or more before the show, 50% if 2 to 24 hours, none under 2 hours.** Create a refund row, call the gateway refund (idempotent key), set seats AVAILABLE, booking CANCELLED. Large refunds need Support approval or higher.
9. **Gateway down or slow:** timeouts, retries with backoff, a circuit breaker. The booking stays PENDING and the user may retry within the hold.
10. **Money** is integer cents plus currency. Never floats.

## 7. Caching, rate limiting, indexes, sharding

| Data | Strategy |
| --- | --- |
| Cities, movies, theatres | TTL 10+ min, delete the key when an admin edits |
| Shows per city and date | TTL 1 to 2 min |
| Seat map | Redis hash per show, updated after each DB change, pushed by WebSocket. Always re-check at lock time. |
| Seat holds (optional front door) | Redis `SET NX EX`, DB still final |
| Posters and trailers | CDN |

Problems to mention: **cache stampede** (many requests miss at once): one loader per key plus random TTL jitter. **Hot key** (the blockbuster's page): a small in-memory cache in each server.

**Search:** Postgres is not good at text search. Elasticsearch is fed from the catalog DB by change-data-capture through Kafka (eventually consistent, which is fine), with filters for city, language, genre and date, plus autocomplete.

**Rate limiting** (token bucket in Redis, atomic via Lua, at the gateway; the algorithms are in the rate-limiter problem)

| Scope | Example limit |
| --- | --- |
| Anonymous browse | 100 per min per IP |
| Logged-in user | 300 per min |
| `POST /bookings` | 5 per min per user |
| Login / OTP | 5 per 10 min per phone and IP |
| Business rules | Max 10 seats per booking, **max 2 active holds per user** (stops bots hoarding seats) |

Return `429` with `Retry-After`. For big releases add a **virtual waiting room**: users get a signed queue token, the room admits N users per second (a Redis sorted set ordered by arrival time), and only admitted tokens may reach the booking APIs. Add CAPTCHA for suspicious clients.

**Indexes** (only for real queries; each index slows writes)

| Table | Index | Query it serves |
| --- | --- | --- |
| show | (city_id, movie_id, start_time) | Shows of a movie in a city on a date |
| show | exclusion constraint on (screen_id, time range) | No overlapping shows on a screen |
| show_seat | PK (show_id, seat_id) | Seat map and the atomic lock |
| show_seat | (locked_until) where status = LOCKED (partial) | Expiry job finds old holds fast |
| booking | (user_id, created_at DESC) | "My bookings" |
| booking | (expires_at) where status = PENDING (partial) | Expire pending bookings |
| booking | unique (idempotency_key) | Retry safety |
| payment | unique (gateway_txn_id), (booking_id) | Webhook dedupe and lookup |
| outbox_event | (id) where published_at is null (partial) | Relay finds unpublished events |
| user | unique (email), unique (phone) | Login |
| seat | unique (screen_id, row_label, seat_no) | Data integrity |
| user_role | (user_id) | Permission lookup |

**Sharding and replication**

- **Catalog data is small and read-heavy:** do not shard. Use a primary, read replicas and cache.
- **Booking data is big and hot:** shard by **show_id** (hash). Seats, bookings and payments of one show sit on one shard, so the lock transaction never spans shards.
- **Do not shard by city:** Mumbai would overload one shard. **Do not shard by user_id:** one show's seats would scatter across shards and the lock would need a distributed transaction.
- Use many **logical shards** (say 256) mapped to few servers, so adding servers means moving shards, not rehashing everything.
- **Put the shard id inside booking_id** so webhooks and "get booking" know where to look.
- "My bookings" crosses shards, so keep a small lookup table sharded by user_id (filled via Kafka).
- Old shows: partition by date, archive to cold storage. Every shard has a replica with automatic failover (multi-AZ); a failover must not lose confirmed bookings, so use synchronous replication for the booking DB.

## 8. What if...? (all failures in one place)

| Situation | Handling |
| --- | --- |
| Two users click the same seat together | The conditional UPDATE lets one win; the other gets "seat taken" |
| User holds seats and leaves | Hold expires (lazy rule plus sweeper); seats become available |
| User pays at minute 9 of 10 | Starting payment extends the hold by about 2 minutes |
| Payment succeeds after the hold expired | If seats are still free, re-confirm; otherwise auto-refund |
| Same request sent twice | Idempotency key on booking and payment |
| Webhook delivered twice | Event id dedupe and unique `gateway_txn_id` |
| Webhook lost | Reconciliation job asks the gateway |
| Payment gateway slow or down | Timeouts, retries, circuit breaker; booking stays PENDING |
| Booking Service crashes mid-way | One DB transaction: all or nothing; the expiry sweeper cleans up |
| Crash after commit, before publishing the event | Outbox row is in the same transaction; the relay publishes it later |
| Redis seat map is stale or down | Reads fall back to the DB; locking always uses the DB, so correctness is unaffected |
| Release-day spike | Waiting room, rate limits, caching, autoscale stateless services |
| Bot grabs many seats | Max 2 active holds, max 10 seats, rate limits, CAPTCHA |
| Notification fails | Retry from Kafka, then dead-letter queue. Booking is unaffected. |
| DB shard primary fails | Promote the synchronous replica; no confirmed booking is lost |
| Theatre cancels a show | Bulk-cancel its bookings, refund 100%, notify (a job, audited) |

## 9. Security and RBAC

**Authentication:** login (password or OTP) gives a short-lived **JWT access token** (15 min) and a refresh token. The gateway verifies signature and expiry. TLS everywhere. Tickets carry a **signed QR** (HMAC of booking id and seat) so the scanner can verify offline and mark each ticket used once.

**Authorization (RBAC):** user has roles, role has permissions, checked on every request. **Deny by default.**

| Permission | Customer | Theatre Admin | Support | Super Admin |
| --- | --- | --- | --- | --- |
| Browse and search | Yes | Yes | Yes | Yes |
| Book and pay | Yes | No | No | No |
| View bookings | Own | Own theatre's shows | Any | Any |
| Cancel booking | Own | No | Any | Any |
| Refund | By policy | No | Up to a limit | Any |
| Manage shows and screens | No | Own theatre | No | Any |
| Manage movies | No | No | No | Yes |
| Manage users and roles | No | No | No | Yes |
| Reports | No | Own theatre | No | All |

**How it works:** `user_role(user_id, role_id, scope_theatre_id)` gives **role plus scope**, and a service check looks like `can(user, "show:create", theatreId)`. Two layers: the gateway checks the role in the token; the service checks **ownership** (a customer cannot read someone else's booking by changing the id in the URL; in the code `cancel` throws unless the booking belongs to the caller). Also: least privilege, an audit log for every admin and refund action, rotate and revoke tokens, never trust a client-sent price or user id.

---

# PART B: LLD

## 10. Approach

Clarify requirements, list **nouns as classes** (User, Show, Seat, ShowSeat, Booking, Payment) and **verbs as methods** (hold, pay, confirm, expire, cancel), draw relations (section 2), choose patterns, code the core flow, discuss concurrency. The core flow here is: **hold seats all-or-nothing, confirm on payment, expire stale holds, cancel with a refund.**

## 11. Class design

```mermaid
classDiagram
  class BookingService {
    +createBooking(idemKey, userId, show, seatIds, now) Booking
    +startPayment(idemKey, booking, now) Payment
    +onPaymentWebhook(eventId, gatewayRef, success, now) void
    +expireHolds(now) int
    +cancel(bookingId, userId, now) long
  }
  class ShowSeat {
    -status
    -holder
    -lockedUntil
    +tryLock(bookingId, now, ttl) boolean
    +confirmFor(bookingId, now) boolean
    +release(bookingId) void
  }
  class Show {
    +seat(id) ShowSeat
  }
  class Booking {
    +moveTo(status) void
  }
  class Payment {
    +moveTo(status) void
  }
  class PricingStrategy {
    <<interface>>
    +price(seat, show) long
  }
  class RefundPolicy {
    <<interface>>
    +refundCents(booking, now) long
  }
  class PaymentGateway {
    <<interface>>
    +createCharge(cents, idemKey) String
    +refund(ref, cents, idemKey) void
  }
  class BookingListener {
    <<interface>>
    +on(event, booking) void
  }
  BookingService --> Show : books seats of
  Show o-- ShowSeat : one per seat
  BookingService --> Booking : creates
  BookingService --> Payment : tracks
  BookingService --> PricingStrategy : prices with
  BookingService --> RefundPolicy : refunds by
  BookingService --> PaymentGateway : charges via
  BookingService --> BookingListener : notifies
  PricingStrategy <|.. SeatTypePricing
  PricingStrategy <|.. WeekendSurcharge
  WeekendSurcharge o-- PricingStrategy : wraps
  RefundPolicy <|.. TimeBasedRefund
  PaymentGateway <|.. FakeGateway
```

Domain classes mirror section 2 (`Seat` is the chair, `ShowSeat` is the chair for one show). Real systems add repositories (`BookingRepository`, `ShowRepository`) so business code contains no SQL; the code below uses in-memory maps in their place.

## 12. Design patterns

| Pattern | Problem it solves | Where here |
| --- | --- | --- |
| **Strategy** | Many ways to do one thing, chosen at runtime | `PricingStrategy` (seat type pricing) and `RefundPolicy` (time-based refund): swap the rule, the service does not change |
| **Decorator** | Add behaviour around an interface without callers knowing | `WeekendSurcharge` wraps any `PricingStrategy` and adds 20% on weekends. Coupons would be one more decorator. |
| **State** | Only some status changes are legal | `BookingStatus.canMoveTo`, `Payment.moveTo`, and the seat status inside `ShowSeat`. A late payment is the one legal `EXPIRED to CONFIRMED`. |
| **Adapter** | Third-party APIs differ | `PaymentGateway` is our tiny interface; one adapter per real gateway (Razorpay, Stripe). Switching does not touch booking logic. Tests use `FakeGateway`. |
| **Observer** | One event, many reactions, no tight coupling | `BookingListener`: confirmed leads to email, SMS, ticket. The service only knows the interface. |
| **Repository** | Business code should not contain SQL | `BookingRepository`, `ShowRepository` (the code uses maps) |
| **Singleton** | Exactly one shared instance | The services, created once through dependency injection, not a hand-written static |

In an interview, name the pattern, say the problem it solves, and show the 5-line version. Do not force a pattern where none fits.

## 13. Core code

Java 17. Compiled and run with `java -ea`; every assertion passes. **All seat concurrency lives in `ShowSeat`:** each seat has its own lock, so users booking different seats never block each other.

```java
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

// ───────────── Catalog: Seat (physical chair), Show, ShowSeat (that chair for ONE show) ─────────────
enum SeatType { SILVER(100), GOLD(150), PREMIUM(200); final int percent; SeatType(int p) { percent = p; } }
record Seat(String id, String row, int no, SeatType type) {}

enum SeatStatus { AVAILABLE, LOCKED, BOOKED }

class ShowSeat {                                                  // all seat concurrency lives here: one lock per seat per show
    final Seat seat; private SeatStatus status = SeatStatus.AVAILABLE; private String holder; private long lockedUntil;
    ShowSeat(Seat s) { seat = s; }
    synchronized SeatStatus status() { return status; }
    synchronized String holder() { return holder; }
    synchronized long lockedUntil() { return lockedUntil; }

    /** Never waits. Free if AVAILABLE, or LOCKED with an expired hold (same rule as the SQL WHERE clause). */
    synchronized boolean tryLock(String bookingId, long now, long ttlMs) {
        if (status == SeatStatus.AVAILABLE || (status == SeatStatus.LOCKED && lockedUntil < now)) {
            status = SeatStatus.LOCKED; holder = bookingId; lockedUntil = now + ttlMs; return true;
        }
        return false;
    }
    synchronized void extend(String bookingId, long until) { if (status == SeatStatus.LOCKED && bookingId.equals(holder)) lockedUntil = Math.max(lockedUntil, until); }
    synchronized void release(String bookingId) { if (status == SeatStatus.LOCKED && bookingId.equals(holder)) { status = SeatStatus.AVAILABLE; holder = null; } }
    /** Payment succeeded. OK if we still hold it, or nobody took it after our hold expired. */
    synchronized boolean confirmFor(String bookingId, long now) {
        boolean ours = status == SeatStatus.LOCKED && bookingId.equals(holder);
        if (ours || status == SeatStatus.AVAILABLE) { status = SeatStatus.BOOKED; holder = bookingId; return true; }
        return false;
    }
    synchronized void unbook(String bookingId) { if (status == SeatStatus.BOOKED && bookingId.equals(holder)) { status = SeatStatus.AVAILABLE; holder = null; } }
}

class Show {
    final String id; final long startTime, basePriceCents; final List<String> rowLabels = new ArrayList<>();
    private final Map<String, ShowSeat> seats = new LinkedHashMap<>(); private final Map<String, List<ShowSeat>> rows = new LinkedHashMap<>();
    Show(String id, long start, long basePriceCents, List<Seat> layout) {
        this.id = id; startTime = start; this.basePriceCents = basePriceCents;
        for (Seat s : layout) { ShowSeat ss = new ShowSeat(s); seats.put(s.id(), ss); rows.computeIfAbsent(s.row(), r -> { rowLabels.add(r); return new ArrayList<>(); }).add(ss); }
    }
    ShowSeat seat(String id) { return seats.get(id); }
    List<ShowSeat> row(int i) { return rows.get(rowLabels.get(i)); }
}

// ───────────── Pricing: Strategy, with a Decorator for surcharges. Money is integer cents. ─────────────
interface PricingStrategy { long price(Seat seat, Show show); }
class SeatTypePricing implements PricingStrategy { public long price(Seat s, Show show) { return show.basePriceCents * s.type().percent / 100; } }
class WeekendSurcharge implements PricingStrategy {               // wraps any pricing and adds 20% on Sat/Sun
    private final PricingStrategy inner; WeekendSurcharge(PricingStrategy inner) { this.inner = inner; }
    public long price(Seat s, Show show) {
        DayOfWeek d = Instant.ofEpochMilli(show.startTime).atZone(ZoneOffset.UTC).getDayOfWeek();
        long p = inner.price(s, show); return (d == DayOfWeek.SATURDAY || d == DayOfWeek.SUNDAY) ? p * 120 / 100 : p;
    }
}
interface RefundPolicy { long refundCents(Booking b, long now); }  // 0 = not allowed
class TimeBasedRefund implements RefundPolicy {                    // 100% if 24h+ before, 50% if 2h+, otherwise none
    public long refundCents(Booking b, long now) {
        long hrs = (b.show.startTime - now) / 3_600_000L;
        return hrs >= 24 ? b.amountCents : hrs >= 2 ? b.amountCents / 2 : 0;
    }
}

// ───────────── Booking and Payment: state machines ─────────────
enum BookingStatus {
    PENDING, CONFIRMED, CANCELLED, EXPIRED;
    boolean canMoveTo(BookingStatus n) {
        return switch (this) { case PENDING -> n != PENDING; case CONFIRMED -> n == CANCELLED; case EXPIRED -> n == CONFIRMED; default -> false; };   // EXPIRED -> CONFIRMED = late payment
    }
}
class Booking {
    final String id, userId; final Show show; final List<ShowSeat> seats; final long amountCents; volatile long expiresAt; private BookingStatus status = BookingStatus.PENDING;
    Booking(String id, String user, Show show, List<ShowSeat> seats, long amount, long expiresAt) { this.id = id; userId = user; this.show = show; this.seats = seats; amountCents = amount; this.expiresAt = expiresAt; }
    synchronized BookingStatus status() { return status; }
    synchronized void moveTo(BookingStatus n) { if (!status.canMoveTo(n)) throw new IllegalStateException(status + " -> " + n); status = n; }
}
enum PayStatus { INITIATED, SUCCESS, FAILED, REFUNDED }
class Payment {
    final String id, bookingId, gatewayRef; final long cents; private PayStatus status = PayStatus.INITIATED;
    Payment(String id, String bookingId, long cents, String ref) { this.id = id; this.bookingId = bookingId; this.cents = cents; gatewayRef = ref; }
    synchronized PayStatus status() { return status; }
    synchronized void moveTo(PayStatus n) {
        boolean ok = (status == PayStatus.INITIATED && (n == PayStatus.SUCCESS || n == PayStatus.FAILED)) || (status == PayStatus.SUCCESS && n == PayStatus.REFUNDED);
        if (!ok) throw new IllegalStateException(status + " -> " + n); status = n;
    }
}
interface PaymentGateway {                                         // Adapter target; one adapter per real provider
    String createCharge(long cents, String idempotencyKey);
    void refund(String gatewayRef, long cents, String idempotencyKey);
}
class FakeGateway implements PaymentGateway {
    final AtomicInteger charges = new AtomicInteger(); final Map<String, Long> refunds = new ConcurrentHashMap<>(); private final Map<String, String> byKey = new ConcurrentHashMap<>();
    public String createCharge(long cents, String key) { return byKey.computeIfAbsent(key, k -> "pay_" + charges.incrementAndGet()); }
    public void refund(String ref, long cents, String key) { refunds.putIfAbsent(key, cents); }   // same key twice = one refund
}

class SeatUnavailableException extends RuntimeException { SeatUnavailableException(String id) { super("seat taken: " + id); } }
interface BookingListener { void on(String event, Booking b); }    // Observer: email, SMS, analytics

// ───────────── BookingService: hold, pay, confirm, expire, cancel ─────────────
class BookingService {
    static final long HOLD_MS = 10 * 60_000L, PAY_EXTEND_MS = 2 * 60_000L; static final int MAX_SEATS = 10, MAX_ACTIVE_HOLDS = 2;
    private final PricingStrategy pricing; private final PaymentGateway gateway; private final RefundPolicy refunds;
    private final Map<String, Booking> bookings = new ConcurrentHashMap<>(), bookingByKey = new ConcurrentHashMap<>();
    private final Map<String, Payment> payments = new ConcurrentHashMap<>(), paymentByKey = new ConcurrentHashMap<>();
    private final Set<String> seenEvents = ConcurrentHashMap.newKeySet(); private final List<BookingListener> listeners = new CopyOnWriteArrayList<>();
    private final AtomicInteger ids = new AtomicInteger();
    BookingService(PricingStrategy p, PaymentGateway g, RefundPolicy r) { pricing = p; gateway = g; refunds = r; }
    void addListener(BookingListener l) { listeners.add(l); }
    private void fire(String ev, Booking b) { listeners.forEach(l -> l.on(ev, b)); }

    /** All-or-nothing hold. Same idempotency key returns the same booking. */
    Booking createBooking(String idemKey, String userId, Show show, List<String> seatIds, long now) {
        return bookingByKey.computeIfAbsent(idemKey, k -> {
            if (seatIds.isEmpty() || seatIds.size() > MAX_SEATS) throw new IllegalArgumentException("1.." + MAX_SEATS + " seats");
            long active = bookings.values().stream().filter(b -> b.userId.equals(userId) && b.status() == BookingStatus.PENDING).count();
            if (active >= MAX_ACTIVE_HOLDS) throw new IllegalStateException("too many active holds");      // stops bots hoarding seats
            String bid = "b" + ids.incrementAndGet(); List<ShowSeat> locked = new ArrayList<>(); long total = 0;
            for (String sid : new TreeSet<>(seatIds)) {                                                    // sorted + de-duplicated
                ShowSeat ss = show.seat(sid);
                if (ss == null || !ss.tryLock(bid, now, HOLD_MS)) { locked.forEach(s -> s.release(bid)); throw new SeatUnavailableException(sid); }   // undo partial locks
                locked.add(ss); total += pricing.price(ss.seat, show);
            }
            Booking b = new Booking(bid, userId, show, locked, total, now + HOLD_MS); bookings.put(bid, b); return b;
        });
    }

    /** Start paying. Extends the hold a little so it cannot expire mid-payment. */
    Payment startPayment(String idemKey, Booking b, long now) {
        return paymentByKey.computeIfAbsent(idemKey, k -> {
            if (b.status() != BookingStatus.PENDING || b.expiresAt < now) throw new IllegalStateException("booking not payable");
            Payment p = new Payment("p" + ids.incrementAndGet(), b.id, b.amountCents, gateway.createCharge(b.amountCents, idemKey));
            long until = Math.max(b.expiresAt, now + PAY_EXTEND_MS); b.expiresAt = until; b.seats.forEach(s -> s.extend(b.id, until));
            payments.put(p.gatewayRef, p); return p;
        });
    }

    /** Gateway calls back. Retries are normal, so each event id is applied once. Never trust the browser redirect. */
    void onPaymentWebhook(String eventId, String gatewayRef, boolean success, long now) {
        if (!seenEvents.add(eventId)) return;
        Payment p = payments.get(gatewayRef); if (p == null) return; Booking b = bookings.get(p.bookingId);
        if (!success) { p.moveTo(PayStatus.FAILED); b.seats.forEach(s -> s.release(b.id)); if (b.status() == BookingStatus.PENDING) b.moveTo(BookingStatus.CANCELLED); return; }
        p.moveTo(PayStatus.SUCCESS);
        if (confirmAll(b, now)) { b.moveTo(BookingStatus.CONFIRMED); fire("CONFIRMED", b); return; }
        gateway.refund(gatewayRef, p.cents, "auto-" + p.id); p.moveTo(PayStatus.REFUNDED);                  // paid, but seats are gone
        if (b.status() == BookingStatus.PENDING) b.moveTo(BookingStatus.CANCELLED); fire("AUTO_REFUNDED", b);
    }
    /** Confirm every seat or none. In SQL this is one transaction; here we undo on partial failure. */
    private boolean confirmAll(Booking b, long now) {
        List<ShowSeat> done = new ArrayList<>();
        for (ShowSeat s : b.seats) { if (s.confirmFor(b.id, now)) done.add(s); else { done.forEach(d -> d.unbook(b.id)); return false; } }
        return true;
    }

    /** Background job: free seats of unpaid bookings whose hold ran out. */
    int expireHolds(long now) {
        int n = 0;
        for (Booking b : bookings.values())
            if (b.status() == BookingStatus.PENDING && b.expiresAt < now) { b.seats.forEach(s -> s.release(b.id)); b.moveTo(BookingStatus.EXPIRED); n++; }
        return n;
    }

    /** Owner cancels a confirmed booking. Returns the refund in cents. */
    long cancel(String bookingId, String userId, long now) {
        Booking b = bookings.get(bookingId);
        if (b == null || !b.userId.equals(userId)) throw new SecurityException("not your booking");          // ownership check
        if (b.status() != BookingStatus.CONFIRMED) throw new IllegalStateException("not confirmed");
        long refund = refunds.refundCents(b, now); if (refund == 0) throw new IllegalStateException("too late to cancel");
        Payment p = payments.values().stream().filter(x -> x.bookingId.equals(bookingId) && x.status() == PayStatus.SUCCESS).findFirst().orElseThrow();
        b.seats.forEach(s -> s.unbook(b.id)); gateway.refund(p.gatewayRef, refund, "cancel-" + p.id); p.moveTo(PayStatus.REFUNDED);
        b.moveTo(BookingStatus.CANCELLED); fire("CANCELLED", b); return refund;
    }
}

/** "Best seats together": the contiguous run in one row closest to the middle of the hall. */
class SeatFinder {
    static List<String> bestContiguous(Show show, int n) {
        List<String> best = null; double bestScore = Double.MAX_VALUE; int rows = show.rowLabels.size();
        for (int r = 0; r < rows; r++) {
            List<ShowSeat> row = show.row(r);
            for (int s = 0; s + n <= row.size(); s++) {
                boolean free = true; for (int i = s; i < s + n; i++) if (row.get(i).status() != SeatStatus.AVAILABLE) { free = false; break; }
                if (!free) continue;
                double score = Math.abs(r - (rows - 1) / 2.0) * 2 + Math.abs(s + (n - 1) / 2.0 - (row.size() - 1) / 2.0);   // rows matter twice as much as column offset
                if (score < bestScore) { bestScore = score; best = new ArrayList<>(); for (int i = s; i < s + n; i++) best.add(row.get(i).seat.id()); }
            }
        }
        return best == null ? List.of() : best;
    }
}

// ───────────── Tests ─────────────
public class Bms {
    static final long MIN = 60_000L, HR = 60 * MIN;
    static Show show(long start) {
        List<Seat> layout = new ArrayList<>();
        for (String row : List.of("A", "B", "C")) for (int no = 1; no <= 6; no++) layout.add(new Seat(row + no, row, no, row.equals("A") ? SeatType.SILVER : row.equals("B") ? SeatType.GOLD : SeatType.PREMIUM));
        return new Show("s1", start, 20_000, layout);
    }

    public static void main(String[] args) throws Exception {
        long sat6pm = LocalDateTime.of(2025, 1, 4, 18, 0).toInstant(ZoneOffset.UTC).toEpochMilli();   // a Saturday
        long mon6pm = LocalDateTime.of(2025, 1, 6, 18, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
        long t0 = mon6pm - 3 * 24 * HR;

        // pricing: type multiplier, then weekend decorator (cents)
        Show wk = show(sat6pm), wd = show(mon6pm);
        PricingStrategy price = new WeekendSurcharge(new SeatTypePricing());
        assert price.price(wd.seat("B1").seat, wd) == 30_000 && price.price(wk.seat("B1").seat, wk) == 36_000 && price.price(wd.seat("A1").seat, wd) == 20_000;

        // happy path: hold -> pay -> webhook -> CONFIRMED, duplicate webhook ignored
        Show s = show(mon6pm); FakeGateway gw = new FakeGateway(); BookingService svc = new BookingService(price, gw, new TimeBasedRefund());
        List<String> events = new ArrayList<>(); svc.addListener((ev, b) -> events.add(ev));
        Booking b1 = svc.createBooking("k1", "u1", s, List.of("B2", "B1"), t0);
        assert b1.amountCents == 60_000 && b1.status() == BookingStatus.PENDING && s.seat("B1").status() == SeatStatus.LOCKED;
        assert svc.createBooking("k1", "u1", s, List.of("B2", "B1"), t0) == b1;                              // idempotent
        Payment p1 = svc.startPayment("pk1", b1, t0 + 1 * MIN);
        assert svc.startPayment("pk1", b1, t0 + 1 * MIN) == p1 && gw.charges.get() == 1;                       // no double charge
        svc.onPaymentWebhook("e1", p1.gatewayRef, true, t0 + 2 * MIN); svc.onPaymentWebhook("e1", p1.gatewayRef, true, t0 + 2 * MIN);
        assert b1.status() == BookingStatus.CONFIRMED && s.seat("B1").status() == SeatStatus.BOOKED && events.equals(List.of("CONFIRMED"));

        // someone else cannot take booked seats; a failed multi-seat request leaves nothing locked
        try { svc.createBooking("k2", "u2", s, List.of("C1", "B1"), t0); assert false; } catch (SeatUnavailableException ok) { }
        assert s.seat("C1").status() == SeatStatus.AVAILABLE;

        // active-hold limit: 2 pending per user
        svc.createBooking("h1", "u3", s, List.of("A1"), t0); svc.createBooking("h2", "u3", s, List.of("A2"), t0);
        try { svc.createBooking("h3", "u3", s, List.of("A3"), t0); assert false; } catch (IllegalStateException ok) { }

        // hold expiry: nothing paid, 10 min later seats are free again for others
        assert svc.expireHolds(t0 + 5 * MIN) == 0 && svc.expireHolds(t0 + 11 * MIN) == 2 && s.seat("A1").status() == SeatStatus.AVAILABLE;
        Booking b4 = svc.createBooking("k4", "u4", s, List.of("A1"), t0 + 12 * MIN); assert b4.status() == BookingStatus.PENDING;

        // payment extends the hold: pay at minute 9 => hold lasts to minute 11
        Show s2 = show(mon6pm); BookingService svc2 = new BookingService(price, new FakeGateway(), new TimeBasedRefund());
        Booking e = svc2.createBooking("x", "u1", s2, List.of("C1"), t0); svc2.startPayment("px", e, t0 + 9 * MIN);
        assert svc2.expireHolds(t0 + 10 * MIN + 30_000) == 0 && svc2.expireHolds(t0 + 11 * MIN + 1) == 1;

        // failed payment releases seats
        Show s3 = show(mon6pm); FakeGateway g3 = new FakeGateway(); BookingService svc3 = new BookingService(price, g3, new TimeBasedRefund());
        Booking f = svc3.createBooking("f", "u1", s3, List.of("C2"), t0); Payment pf = svc3.startPayment("pf", f, t0);
        svc3.onPaymentWebhook("ef", pf.gatewayRef, false, t0 + MIN);
        assert f.status() == BookingStatus.CANCELLED && s3.seat("C2").status() == SeatStatus.AVAILABLE && pf.status() == PayStatus.FAILED;

        // LATE payment, seat still free => re-confirmed. Seat taken meanwhile => automatic refund.
        Show s4 = show(mon6pm); FakeGateway g4 = new FakeGateway(); BookingService svc4 = new BookingService(price, g4, new TimeBasedRefund());
        Booking l1 = svc4.createBooking("l1", "u1", s4, List.of("C3"), t0); Payment pl1 = svc4.startPayment("pl1", l1, t0 + 9 * MIN);
        Booking l2 = svc4.createBooking("l2", "u1", s4, List.of("C4"), t0); Payment pl2 = svc4.startPayment("pl2", l2, t0 + 9 * MIN);
        assert svc4.expireHolds(t0 + 12 * MIN) == 2;
        Booking thief = svc4.createBooking("t", "u9", s4, List.of("C4"), t0 + 13 * MIN);                       // takes C4, leaves C3 free
        svc4.onPaymentWebhook("el1", pl1.gatewayRef, true, t0 + 20 * MIN);
        svc4.onPaymentWebhook("el2", pl2.gatewayRef, true, t0 + 20 * MIN);
        assert l1.status() == BookingStatus.CONFIRMED && s4.seat("C3").status() == SeatStatus.BOOKED;
        assert pl2.status() == PayStatus.REFUNDED && g4.refunds.size() == 1 && s4.seat("C4").holder().equals(thief.id);

        // cancel + refund tiers: 24h+ = 100%, 2h-24h = 50%, under 2h = refused, only the owner may cancel
        Show s5 = show(mon6pm); FakeGateway g5 = new FakeGateway(); BookingService svc5 = new BookingService(price, g5, new TimeBasedRefund());
        long[] nowAt = { mon6pm - 25 * HR, mon6pm - 3 * HR, mon6pm - 1 * HR }; String[] seat = { "A1", "A2", "A3" }; long[] expect = { 20_000, 10_000, 0 };
        for (int i = 0; i < 3; i++) {
            Booking c = svc5.createBooking("c" + i, "u1", s5, List.of(seat[i]), nowAt[i] - MIN); Payment pc = svc5.startPayment("pc" + i, c, nowAt[i] - MIN);
            svc5.onPaymentWebhook("ec" + i, pc.gatewayRef, true, nowAt[i] - MIN);
            try { svc5.cancel(c.id, "intruder", nowAt[i]); assert false; } catch (SecurityException ok) { }
            if (expect[i] > 0) { assert svc5.cancel(c.id, "u1", nowAt[i]) == expect[i] && s5.seat(seat[i]).status() == SeatStatus.AVAILABLE; }
            else { try { svc5.cancel(c.id, "u1", nowAt[i]); assert false; } catch (IllegalStateException ok) { } }
        }

        // best seats together: centre-most run, then the next best after a seat is taken
        Show s6 = show(mon6pm); assert SeatFinder.bestContiguous(s6, 2).equals(List.of("B3", "B4"));
        s6.seat("B3").tryLock("x", t0, HR); s6.seat("B3").confirmFor("x", t0);
        assert SeatFinder.bestContiguous(s6, 2).equals(List.of("B4", "B5")) && SeatFinder.bestContiguous(s6, 7).isEmpty();

        // CONCURRENCY 1: 64 users race for the same seat => exactly one wins
        Show s7 = show(mon6pm); BookingService svc7 = new BookingService(price, new FakeGateway(), new TimeBasedRefund());
        AtomicInteger wins = new AtomicInteger(); ExecutorService pool = Executors.newFixedThreadPool(16); List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < 64; i++) { final int u = i; fs.add(pool.submit(() -> { try { svc7.createBooking("r" + u, "user" + u, s7, List.of("B3"), t0); wins.incrementAndGet(); } catch (SeatUnavailableException ex) { } })); }
        for (Future<?> fu : fs) fu.get(); assert wins.get() == 1;

        // CONCURRENCY 2: opposite seat order [A,B] vs [B,A], many racers => one winner, loser holds nothing (no deadlock, no half-booking)
        Show s8 = show(mon6pm); BookingService svc8 = new BookingService(price, new FakeGateway(), new TimeBasedRefund());
        AtomicInteger w2 = new AtomicInteger(); fs.clear();
        for (int i = 0; i < 64; i++) { final int u = i; fs.add(pool.submit(() -> { try { svc8.createBooking("q" + u, "user" + u, s8, u % 2 == 0 ? List.of("C5", "C6") : List.of("C6", "C5"), t0); w2.incrementAndGet(); } catch (SeatUnavailableException ex) { } })); }
        for (Future<?> fu : fs) fu.get(); pool.shutdown();
        assert w2.get() == 1 && s8.seat("C5").holder().equals(s8.seat("C6").holder()) && s8.seat("C5").status() == SeatStatus.LOCKED;

        System.out.println("ALL OK");
    }
}
```

**Why this is safe:**

- **One lock per seat per show.** Different seats never contend; the same seat is decided by `synchronized tryLock`.
- **No deadlock:** seats are locked in **sorted order** and `tryLock` **never waits**. On the first failure the service releases what it took, so a loser holds nothing.
- **All-or-nothing:** a booking either holds every requested seat or none. Confirmation also undoes itself if one seat cannot be confirmed (in SQL, the transaction rollback does this).
- **Expiry is lazy and explicit:** `tryLock` treats an expired hold as free (same as the SQL `WHERE`), and `expireHolds` is the sweeper that cleans bookings.
- **Late payment:** `confirmFor` accepts a seat that is still ours or has become AVAILABLE; otherwise the money is refunded automatically.
- **Idempotency:** `computeIfAbsent` on the key makes retries return the same booking or payment; webhooks are deduped by event id.
- **Money** is `long` cents; **state machines** reject illegal transitions.

**What the tests prove:** pricing by seat type and weekend (in cents); hold, pay, webhook and CONFIRMED, with the duplicate webhook ignored and the second payment call not charging twice; a failed multi-seat request leaves nothing locked; the third active hold is refused; holds expire at 10 minutes and the seats can be rebooked; paying at minute 9 extends the hold to minute 11; a failed payment releases seats; a late payment with the seat still free is confirmed, and one whose seat was taken is **auto-refunded**; cancel refunds 100% at 25 hours, 50% at 3 hours, refuses at 1 hour, and refuses a non-owner; best-seat search picks the centre-most run and moves on when a seat is taken; **64 threads racing for one seat give exactly 1 winner; 64 threads asking for the same two seats in opposite orders give exactly 1 winner, one booking holding both seats, no deadlock.** I also broke `tryLock` on purpose in a scratch copy to confirm the tests fail when the lock is wrong.

**Known shortcuts:** state is in memory (production: the SQL in sections 5 and 6); `expireHolds` is a method you call (production: a scheduled job); the per-user hold limit can be exceeded by two simultaneous requests from the same user (it is a soft anti-bot limit); the compensating undo in `confirmAll` stands in for a DB transaction; webhook signature verification, the outbox relay, Redis seat map, WebSocket, search and RBAC are described but not coded; the SQL and Redis snippets were not executed (the Java was).

**Easy extensions:** coupons (another `PricingStrategy` decorator or a list of discount rules); dynamic pricing by demand (a new strategy); a new payment gateway (one adapter); a seat-type or layout change (data only); waitlist for sold-out shows (a queue per show, notify on cancellation); group booking limits (a validation rule); food add-ons (extra line items on the booking); seat-hold countdown in the UI (send `expiresAt`, the server stays the source of truth).

---

## 14. Interview cheat sheet

**HLD order:** requirements, numbers, entities, architecture, APIs, booking flow and the double-booking fix, payments, caching, search, rate limiting and waiting room, indexes, sharding, failures, RBAC.
**LLD order:** requirements, entities, relations, patterns, core code, concurrency, extensions.

| Question | Short answer |
| --- | --- |
| How do you stop double booking? | One atomic conditional UPDATE on `show_seat`; seats held 10 minutes; losers get "seat taken" |
| Why SQL, not NoSQL? | Booking needs ACID and unique constraints; the data is small and relational |
| How do you avoid deadlocks on multiple seats? | Lock in sorted order and never wait; undo on failure |
| How does expiry work? | Lazy (`locked_until < now` counts as free) plus a sweeper job |
| User pays at the last second? | Starting payment extends the hold by about 2 minutes |
| Payment succeeds after expiry? | Re-confirm if seats are free, otherwise auto-refund |
| Duplicate request or webhook? | Idempotency key, event id dedupe, unique `gateway_txn_id` |
| Shard key? | `show_id`, so a show's seats and bookings stay on one shard |
| How do you keep the seat map fresh? | Redis hash updated after each commit, WebSocket push, DB re-check at lock time |
| Release-day spike? | Waiting room, rate limits, cache, CDN, autoscale, per-show queue for the hottest shows |
| How do you stop bots? | Max 2 holds, max 10 seats, rate limits, CAPTCHA, waiting room |
| Why Kafka and an outbox? | Tickets and messages are never lost or sent twice, and never block booking |
| Who can refund? | Policy for the customer; Support up to a limit; Super Admin any; all audited |
| How do you prevent overlapping shows? | A database exclusion constraint on (screen, time range) |

**Golden rules:** state assumptions, start simple and add depth when asked, explain the trade-off behind every choice, and practise telling the seat-locking story in 2 minutes: "`show_seat` row per seat per show, one conditional UPDATE decides the winner, hold 10 minutes with lazy expiry, pay, webhook confirms in one transaction". Similar problems: parking lot, hotel booking, flight booking, concert ticketing, restaurant reservations.
