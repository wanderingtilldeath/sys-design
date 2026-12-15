# Design a Rate-Limited API Platform (HLD + LLD)

A rate limiter alone is a toy. In a real product the limit depends on the **plan the customer paid for**, and only certain people may change keys, plans and rules. So this design covers rate limiting, caching, sharding, RBAC and payments together.

## 1. Requirements and scope

| | Details |
| --- | --- |
| **Functional** | Limit requests per org and endpoint using the org's plan. Over limit: HTTP 429 with `Retry-After`. Orgs create and revoke API keys. Members have roles. Upgrade a plan by paying. Meter usage, enforce a monthly quota, bill overage. Admins edit plan limits. |
| **Non-functional** | Limiter adds under 5 ms per request. Count is shared across many gateways. **If the limiter breaks, let traffic through (fail open); if auth or RBAC breaks, block (fail closed).** No double charge. Plan changes apply within seconds. Secure access (RBAC). |
| **Out of scope** (say it aloud) | Network-level DDoS (CDN/WAF), tax invoices, SSO, per-request cost weighting. |
| **Numbers** | 50M daily users x 40 calls = 2B calls per day, about 23k per second, **peak about 70k per second**. Every call is one limiter check, so about 70k Redis ops per second (one node tops out near 100k). About 20M active counters x 100 B = **2 GB**. The state is tiny, so **latency and atomicity are the problem, not storage**. |

---

# PART A: HLD

## 2. Entities and relationships

```mermaid
erDiagram
  ORG ||--o{ MEMBERSHIP : has
  USER ||--o{ MEMBERSHIP : "joins via"
  ROLE ||--o{ MEMBERSHIP : "assigned in"
  ROLE ||--o{ ROLE_PERMISSION : grants
  PERMISSION ||--o{ ROLE_PERMISSION : "granted via"
  ORG ||--o{ API_KEY : owns
  ORG ||--o{ SUBSCRIPTION : has
  PLAN ||--o{ SUBSCRIPTION : "chosen in"
  PLAN ||--o{ PLAN_LIMIT : defines
  SUBSCRIPTION ||--o{ INVOICE : bills
  INVOICE ||--o{ PAYMENT : "paid by"
  ORG ||--o{ USAGE_DAILY : meters
  ORG ||--o{ AUDIT_LOG : records
```

| Entity | Key fields | Notes |
| --- | --- | --- |
| **org** | id, name, status | The tenant. Almost every table carries `org_id`; it is the **shard key** and the isolation boundary. |
| **user** | id, email (unique), auth id | A person. Belongs to orgs through membership. |
| **membership** | user_id, org_id, role_id | One role per user per org. Unique (user_id, org_id). |
| **role** | id, name, org_id (null = built-in) | Built-in: Owner, Admin, Developer, Billing, Viewer. Custom roles later. |
| **permission** | id, `resource:action` | e.g. `keys:create`. Linked to roles by **role_permission**. |
| **api_key** | id, org_id, **key_hash**, prefix, scopes[], created_by, expires_at, revoked_at | Raw key shown once, only its SHA-256 hash is stored. Prefix (first 8 chars) is for display. |
| **plan** | id, name, price_cents, interval, monthly_quota | Free / Pro / Enterprise. |
| **plan_limit** | plan_id, endpoint, algorithm, limit, window_ms | The rate rule: which algorithm, how many, per what window. |
| **subscription** | id, org_id, plan_id, status (ACTIVE / PAST_DUE / CANCELED), period_end, grace_until | What the org is on right now. |
| **invoice** | id, subscription_id, period, amount_cents, status | Base price plus overage. |
| **payment** | id, invoice_id, amount_cents, status, **idempotency_key** (unique), **provider_ref** (unique) | One attempt to collect money. Never store card data, only provider tokens. |
| **usage_daily** | PK (org_id, day, endpoint), count | Rolled-up usage. Source of truth for quota and overage billing. |
| **audit_log** | id, org_id, actor, action, target, result, at | Append-only. Includes denials. |

`plan_limit` is the *rule*; the Redis counter is the *state*. Mixing these up is the most common mistake: rules are rarely changed and cached for a long time, counters change on every request and are never cached, they are the source.

**Payment lifecycle** (subscription: ACTIVE to PAST_DUE to CANCELED):

```mermaid
stateDiagram-v2
  direction LR
  [*] --> PENDING
  PENDING --> SUCCEEDED : webhook ok
  PENDING --> FAILED : webhook failed
  SUCCEEDED --> REFUNDED : refund
```

## 3. Architecture

```mermaid
flowchart LR
  C["Client"] --> LB["Load balancer"]
  LB --> GW["API Gateway - Auth, RBAC, Rate limit"]
  GW --> SVC["Backend services"]
  GW --> R[("Redis cluster - counters and caches")]
  GW -.->|usage events| K[["Kafka"]]
  K --> AGG["Usage aggregator"]
  AGG --> DB[("Postgres - sharded by org_id")]
  D["Dashboard"] --> PA["Platform API - orgs, keys, plans, billing"]
  PA --> DB
  PA --> PP["Payment provider"]
  PP -.->|webhook| PA
  PA -.->|"pub/sub: plan.changed, key.revoked"| GW
```

| Component | Job | Why |
| --- | --- | --- |
| Gateway (+ LB) | Auth, RBAC, rate limit, then route | The cheapest place to reject abuse (nothing downstream is touched) and one policy instead of one per service. |
| Redis cluster | Rate-limit counters and caches | Many gateways serve the same org, so the count must be shared; Redis is fast enough for every request. |
| Platform API | Orgs, members, keys, plans, billing (control path) | Rare, must be correct. Writes to Postgres, then **pushes** changes to gateway caches. |
| Postgres | Source of truth | Transactions, unique constraints (idempotency), row locks. |
| Kafka + aggregator | Usage events to `usage_daily` | Metering never blocks a request. |
| Payment provider | Charges, webhooks, refunds | Isolated and slow; we never see card data (small PCI scope). |

The hot path only reads caches. Slow careful work (billing, role changes) happens on the control path and pushes changes outward.

## 4. Key APIs

| API | Who | Notes |
| --- | --- | --- |
| Any product API call with `Authorization: Bearer sk_...` | API key | Gateway answers 401 / 403 / 429 / passes through |
| `POST /orgs/{id}/keys` {scopes} | Owner, Admin, Developer | Scopes capped by the creator's permissions. Returns the raw key once. |
| `DELETE /orgs/{id}/keys/{keyId}` | Owner, Admin, Developer | Sets `revoked_at`, publishes `key.revoked` |
| `GET /orgs/{id}/usage?month=` | Any member | From `usage_daily` |
| `POST /orgs/{id}/subscription/upgrade` {plan}, header Idempotency-Key | Owner, Billing | Creates a PENDING payment, returns provider checkout |
| `POST /payments/webhook` | Provider only | Signature verified, event id deduped |
| `PUT /admin/plans/{id}/limits` | Super Admin | Publishes `plan.changed` |

Client-facing limit response: `429 Too Many Requests`, `Retry-After: 5`, `X-RateLimit-Remaining: 0`. Clients should back off exponentially with jitter.

## 5. Rate limiting and the double-count fix

Example: **5 requests per minute.**

| Algorithm | Idea | Memory per user | Catch |
| --- | --- | --- | --- |
| **Token bucket** (default) | Bucket of 5 tokens, refilled 1 per 12 s, a request takes one. A quiet user can burst 5, then 1 per 12 s. | 2 numbers | Allows bursts (usually wanted) |
| **Fixed window** | Counter per clock minute | 1 number | Edge burst: 5 at 12:00:55 + 5 at 12:01:02 = 10 in 7 s |
| **Sliding log** | Keep every request time of the last minute and count | up to `limit` timestamps | Exact, but memory grows with the limit. Good for tiny limits (login). |
| **Sliding counter** | `prev x (share of prev window still inside the last minute) + curr`. At 12:01:15: `5 x 0.75 = 3.75`, so one more fits. | 2 numbers | An estimate, very close in practice. Good for strict caps. |

Leaky bucket (a queue drained at a fixed rate) is for smoothing traffic into a fixed-rate downstream. Token bucket **refills lazily**: no timer, on each request compute `tokens = min(cap, tokens + elapsed x rate)`.

**The race:** two gateways read `99`, both allow, both write `100`, and the limit leaks. Read, decide and write must be **one indivisible step**.

| Option | Verdict |
| --- | --- |
| **Redis Lua script** | Recommended: atomic on the node, one round trip, uses Redis's own clock |
| Single `INCR` | Enough for fixed window only. Set `EXPIRE` in the same script, or a crash leaves a key that never expires. |
| Distributed lock | Correct but slow. Not on the hot path. |
| `GET` then `SET` from the app | **Wrong.** This is the race. |

```lua
-- KEYS[1] bucket key; ARGV: capacity, refill tokens per ms, ttl ms
local t = redis.call('TIME'); local now = t[1] * 1000 + math.floor(t[2] / 1000)
local cap, rate, ttl = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local d = redis.call('HMGET', KEYS[1], 't', 'ts')
local tokens, ts = tonumber(d[1]), tonumber(d[2])
if tokens == nil then tokens = cap; ts = now end
tokens = math.min(cap, tokens + (now - ts) * rate)
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 't', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], ttl)               -- idle users vanish on their own
return { allowed, math.floor(tokens) }
```

Redis's clock is used because gateway clocks differ by ms to seconds. **Key = `rl:{org}:{endpoint}`**, so everyone in an org shares the plan's allowance. Use a loose per-IP limit for anonymous traffic (weak: NATs share IPs, attackers rotate them).

**Limit vs quota:** a *limit* is short-window protection (100/min), lives in Redis, may be slightly inexact. A *quota* is a monthly allowance read from `usage_daily` (plus a Redis counter `quota:{org}:{yyyymm}` synced every minute so the hot path never touches SQL) and drives billing.

## 6. Payments

1. **Create:** `POST .../upgrade` with an `Idempotency-Key`. Insert payment PENDING, ask the provider to charge, return the checkout link. Same key again returns the same payment, so **no double charge** (a unique index enforces it even if code races).
2. **Pay:** the user pays on the provider's page. We never see card data. We do **not** trust the browser redirect as proof; the client polls for status.
3. **Confirm:** provider calls our webhook. We **verify the HMAC signature**, then apply the event **once** (store the event id; providers retry). In one transaction: payment SUCCEEDED, subscription set to the new plan, outbox event inserted. A relay publishes `plan.changed`, and gateways pick up the new limits in seconds.
4. **Failure:** payment FAILED, plan unchanged. A dead payment cannot be revived by a late event (the state machine throws).
5. **Order matters:** money first, entitlement second. Limits change only after confirmed payment.
6. **Money** is integer cents plus currency. Never floats.
7. **Recurring billing:** a monthly job builds the invoice: `price + overage`, where `overage = max(0, used - quota) x unit_price` and `used` comes from `usage_daily`. Card failures use **dunning**: retry on day 1, 3, 5, then subscription `PAST_DUE` with `grace_until` (+7 days), then the org is **downgraded to Free limits** (throttle, never delete data).
8. **Reconciliation job (nightly):** compare the provider's payment list with ours; alert on mismatches (lost webhook, PENDING stuck for N minutes) and fix them through the provider's status API.
9. **Refund:** create a refund row, call the provider refund (idempotent), payment REFUNDED. Large refunds need Billing or Owner approval.
10. **Provider down or slow:** timeouts, retries with backoff, circuit breaker. The payment stays PENDING and the user may retry. Multi-step flows (charge, activate, email) are a **SAGA**; each step has a compensating action.

## 7. Caching, platform rate limits, indexes, sharding

Every request needs three facts: who is this key, may it call the API, what is its limit. Postgres at 70k per second is not an option, so each fact is cached.

| Data | Strategy |
| --- | --- |
| key hash to {org, scopes, revoked} | Gateway memory (L1), then Redis (L2), then Postgres. TTL 60 s, evicted by `key.revoked`. |
| Unknown key (**negative cache**) | Memory, TTL 30 s. Stops key-guessing floods from reaching the DB. |
| org to plan to plan_limits | Memory, TTL 30 s, evicted by `plan.changed` |
| role to permissions | Memory, TTL 5 min, evicted by `role.changed` |
| Rate-limit counters | **Redis only**, TTL = window. This is the state itself, not a cache. |

Pattern: **cache-aside** (miss, load from DB, store). Events evict early; the TTL is the safety net if an event is lost (worst case a revoked key works for about 60 s). **Stampede** (hot key expires, 1,000 requests hit the DB): one loader per key, others wait, plus random TTL jitter. **Hot key:** the L1 memory cache absorbs it.

**Rate limits on the platform itself** (token bucket in Redis, at the gateway)

| Scope | Example limit |
| --- | --- |
| Anonymous traffic | 100 per min per IP |
| An org's API calls | The plan's `plan_limit` (e.g. Free 3/min on `/search`, Pro 100/min) |
| `POST /keys` | 5 per min per user |
| Upgrade / payment calls | 3 per min per org |
| Login / OTP | 5 per 10 min per phone and IP (**fail closed**) |

**Indexes** (only for real queries; each index slows writes)

| Table | Index | Query it serves |
| --- | --- | --- |
| api_key | unique (key_hash) | Lookup on every cache miss |
| api_key | (org_id) | Dashboard key list |
| membership | unique (user_id, org_id) | Role lookup, no duplicate memberships |
| subscription | (org_id) where status in (ACTIVE, PAST_DUE) | Current plan, tiny partial index |
| plan_limit | (plan_id, endpoint) | Limit for a plan and endpoint |
| payment | unique (idempotency_key) | No double charge, enforced by the DB |
| payment | unique (provider_ref) | Webhook lookup and dedupe |
| usage_daily | PK (org_id, day, endpoint) | Usage this month = range scan on (org, day) |
| audit_log | (org_id, created_at DESC) | "Latest 50 for my org" |

Rules of thumb: equality column before the range or sort column; partial index for "live rows only"; unique index to enforce a rule. The raw API key is never stored. The key is 128 random bits, so a fast SHA-256 is fine (passwords would need bcrypt or argon2).

**Sharding and replication**

- **Redis counters:** shard by `hash(key)` with consistent hashing or Redis Cluster slots, so adding a node moves only about 1/N of keys. One user's state sits on one node, so the Lua script stays atomic with no cross-node transaction. A moved key restarts with a full bucket, which is harmless. Replicas for failover. Replication is async, so a failover can lose a few ms of counts and a few extra requests slip through (fine for limits, not for billing).
- **One huge global limit** ("1,000/s for the whole API") makes a hot shard: split it into K sub-counters of `limit/K`, pick one at random.
- **Fewer Redis hops:** each gateway grabs tokens in batches of 10 and spends them locally. About 10x fewer calls, at the cost of overshoot up to (batch x gateways). Once a key is denied, remember "blocked until T" locally.
- **Postgres:** shard by **org_id**, so a tenant's data stays on one shard and most queries touch one shard. Read replicas for dashboards. `usage_daily` and `audit_log` are **partitioned by time** (drop old partitions cheaply). A giant tenant gets its own shard. Do not shard by user: orgs are the unit of isolation.
- **Metering pipeline:** the gateway batches `{org, endpoint, count}` events and sends them async. Kafka partitioned by org_id, then the aggregator upserts `INSERT ... ON CONFLICT (org_id, day, endpoint) DO UPDATE SET count = count + EXCLUDED.count`. Kafka is at-least-once, so for billing-grade numbers store the batch id (or partition and offset) in the same transaction to skip replays.
- **Multi-region:** enforce per-region limits (`limit / regions`) with no cross-region calls. A strict global cap needs async syncing and still overshoots briefly.

## 8. What if...? (all failures in one place)

| Situation | Handling |
| --- | --- |
| **Redis slow or down** | **Fail open**: allow, alert, optional coarse in-memory limiter per gateway. The limiter protects the product, it must not become the outage. Use a ~5 ms timeout. |
| Redis down on login / OTP / payment endpoints | **Fail closed**: here no limiting is worse than blocking. |
| **Auth or RBAC store unreachable, cache cold** | **Fail closed** (401 / 503). Never guess permissions. |
| Redis failover, replica behind | A few ms of counts lost, some extra requests pass. Acceptable. |
| Plan upgraded but caches stale | Postgres is strong; caches up to ~30 s stale. Acceptable. |
| Key revoked but cached | Up to ~60 s, shorter via the `key.revoked` event |
| Same upgrade request sent twice | Idempotency key |
| Webhook delivered twice | Event id dedupe, plus unique `provider_ref` |
| Webhook lost | Reconciliation job asks the provider |
| Payment fails every retry | PAST_DUE, grace period, downgrade to Free limits |
| Usage event lost or duplicated | Limits tolerate small error; billing uses deduped rollups |
| Platform API crashes mid-upgrade | One DB transaction: all or nothing; outbox event is never lost |
| Traffic spike from one abuser | Per-org limit plus local "blocked until T"; per-IP shield |

## 9. Security and RBAC

**Authentication:** humans log in (password or OTP) and get a short-lived **JWT** (15 min) plus a refresh token. Machines use **API keys** (hash only stored, revocable, optional expiry). TLS everywhere.

**Authorization (RBAC):** `user -> membership -> role -> permissions`, scoped to an org, checked on every request. **Deny by default.**

| Permission | Owner | Admin | Developer | Billing | Viewer |
| --- | --- | --- | --- | --- | --- |
| `api:call` | Yes | Yes | Yes | No | No |
| `keys:create` | Yes | Yes | Yes | No | No |
| `keys:read` | Yes | Yes | Yes | No | Yes |
| `rules:write` | Yes | Yes | No | No | No |
| `billing:manage` | Yes | No | No | Yes | No |
| `usage:read` | Yes | Yes | Yes | Yes | Yes |

**Two layers:**
1. **Control path (human in the dashboard):** token says who the user is, then membership for the org in the URL, then the role's permissions (cached). The **org_id comes from the verified membership, never from the request body**. Trusting a client-sent org id is how tenants read each other's data.
2. **Data path (machine with an API key):** the key stores **scopes**, and a key can only get scopes its creator has (`requested ∩ creator's permissions`). A Developer cannot mint a key with `billing:manage`. The gateway's RBAC filter checks `api:call` after auth and **before** the rate limiter, so unauthorized traffic never burns anyone's quota.

Also: least privilege, audit log for every change (role, key, plan) and every denial, revocation sets `revoked_at` and publishes an event. Later: custom roles per org, `members:manage`, per-endpoint key scopes, SSO group to role mapping.

---

# PART B: LLD

## 10. Approach

Clarify requirements, list **nouns as classes** and **verbs as methods**, draw relations (section 2), choose patterns, code the core flow, discuss concurrency. Here the core flow is "a request passes the gateway chain" and "an upgrade is confirmed by a webhook".

## 11. Class design

```mermaid
classDiagram
  class Gateway {
    +handle(apiKey, endpoint) Response
  }
  class Filter {
    <<interface>>
    +apply(ctx) Response
  }
  class RateLimitStrategy {
    <<interface>>
    +tryAcquire(key) Decision
  }
  class StrategyFactory {
    +create(planLimit, clock) RateLimitStrategy
  }
  class Subscriptions {
    +planOf(org) String
    +setPlan(org, plan) void
    +onChange(listener) void
  }
  class Billing {
    +startUpgrade(org, plan, cents, idemKey) Payment
    +onWebhook(eventId, providerRef, success) void
  }
  class PaymentGateway {
    <<interface>>
    +charge(cents, idemKey) String
  }
  class Rbac {
    +can(role, perm) boolean
    +keyScopes(role, requested) Set
  }
  Gateway o-- Filter
  Filter <|.. AuthFilter
  Filter <|.. RbacFilter
  Filter <|.. RateLimitFilter
  AuthFilter --> ApiKeyStore : looks up hash
  ApiKeyStore --> Rbac : caps scopes
  RateLimitFilter --> Subscriptions : reads plan
  RateLimitFilter --> StrategyFactory : builds
  StrategyFactory --> RateLimitStrategy : creates
  RateLimitStrategy <|.. TokenBucket
  RateLimitStrategy <|.. FixedWindow
  RateLimitStrategy <|.. SlidingWindowLog
  RateLimitStrategy <|.. SlidingWindowCounter
  Billing --> PaymentGateway : charges via
  PaymentGateway <|.. FakeProviderAdapter
  Billing --> Payment : tracks
  Billing --> Subscriptions : sets plan
```

Domain classes mirror section 2. Real systems add repositories (`ApiKeyRepository`, `SubscriptionRepository`) so business code contains no SQL; the code below uses in-memory maps in their place.

## 12. Design patterns

| Pattern | Problem it solves | Where here |
| --- | --- | --- |
| **Strategy** | Many ways to do one thing, chosen at runtime | `RateLimitStrategy`: one class per algorithm, the plan row picks which. Overage pricing (flat vs tiered) is the same idea. |
| **Factory** | Callers should not know which class to create | `StrategyFactory.create(PlanLimit)` turns a DB row (algorithm name + numbers) into a strategy; built once per (plan, endpoint) and reused |
| **Chain of Responsibility** | A request passes several checks; each can stop it | Gateway: Auth, then RBAC, then RateLimit. Each answers (401 / 403 / 429) or passes on. Order matters: cheap and strict first. A new step (IP allow-list) is a new filter. |
| **State** | Only some status changes are legal | `PayStatus.canGoTo`; subscription ACTIVE, PAST_DUE, CANCELED works the same way |
| **Adapter** | Third-party APIs differ | `PaymentGateway` is our tiny interface; one adapter per provider translates. Switching providers does not touch billing. Tests use a fake. |
| **Cache-aside (a caching proxy)** | Callers should not know where data came from | Key, plan and permission lookups check memory, then Redis, then DB |
| **Observer / pub-sub** | One event, many reactions, no tight coupling | `Subscriptions.onChange`: plan change evicts caches, writes audit, sends email. In production Redis pub/sub or Kafka. |

In an interview, name the pattern, say the problem it solves, and show the 5-line version. Do not force a pattern where none fits.

## 13. Core code

Java 17. Compiled and run with `java -ea`; every assertion passes. Per-user state lives in a `ConcurrentHashMap`, and each call does `synchronized` on **that user's** state object (read, decide, update as one step).

```java
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

// ───────────── 1. Rate-limit algorithms (Strategy). Each keeps per-key state and locks only that key. ─────────────
interface Clock { long now(); }
record Decision(boolean allowed, long retryAfterMs) {}
interface RateLimitStrategy { Decision tryAcquire(String key); }

class TokenBucket implements RateLimitStrategy {          // bursts allowed, lazy refill, no timer thread
    private static class Bucket { double tokens; long last; }
    private final int cap; private final double perMs; private final Clock clock;
    private final ConcurrentHashMap<String, Bucket> map = new ConcurrentHashMap<>();
    TokenBucket(int limit, long windowMs, Clock c) { cap = limit; perMs = (double) limit / windowMs; clock = c; }
    public Decision tryAcquire(String key) {
        long now = clock.now();
        Bucket b = map.computeIfAbsent(key, k -> { Bucket x = new Bucket(); x.tokens = cap; x.last = now; return x; });
        synchronized (b) {
            b.tokens = Math.min(cap, b.tokens + (now - b.last) * perMs); b.last = now;
            if (b.tokens >= 1) { b.tokens--; return new Decision(true, 0); }
            return new Decision(false, (long) Math.ceil((1 - b.tokens) / perMs));
        }
    }
}

class FixedWindow implements RateLimitStrategy {          // 1 counter, but 2x burst at a window edge
    private static class Win { long start; int n; }
    private final int limit; private final long w; private final Clock clock;
    private final ConcurrentHashMap<String, Win> map = new ConcurrentHashMap<>();
    FixedWindow(int limit, long windowMs, Clock c) { this.limit = limit; w = windowMs; clock = c; }
    public Decision tryAcquire(String key) {
        long now = clock.now(), start = now - now % w;
        Win x = map.computeIfAbsent(key, k -> new Win());
        synchronized (x) {
            if (x.start != start) { x.start = start; x.n = 0; }
            if (x.n < limit) { x.n++; return new Decision(true, 0); }
            return new Decision(false, start + w - now);
        }
    }
}

class SlidingWindowLog implements RateLimitStrategy {     // exact, memory = up to `limit` timestamps per key
    private final int limit; private final long w; private final Clock clock;
    private final ConcurrentHashMap<String, ArrayDeque<Long>> map = new ConcurrentHashMap<>();
    SlidingWindowLog(int limit, long windowMs, Clock c) { this.limit = limit; w = windowMs; clock = c; }
    public Decision tryAcquire(String key) {
        long now = clock.now();
        ArrayDeque<Long> log = map.computeIfAbsent(key, k -> new ArrayDeque<>());
        synchronized (log) {
            while (!log.isEmpty() && log.peekFirst() <= now - w) log.pollFirst();
            if (log.size() < limit) { log.addLast(now); return new Decision(true, 0); }
            return new Decision(false, log.peekFirst() + w - now);
        }
    }
}

class SlidingWindowCounter implements RateLimitStrategy { // 2 counters, weighted blend, near-exact
    private static class Win { long start; int curr, prev; }
    private final int limit; private final long w; private final Clock clock;
    private final ConcurrentHashMap<String, Win> map = new ConcurrentHashMap<>();
    SlidingWindowCounter(int limit, long windowMs, Clock c) { this.limit = limit; w = windowMs; clock = c; }
    public Decision tryAcquire(String key) {
        long now = clock.now(), start = now - now % w;
        Win x = map.computeIfAbsent(key, k -> new Win());
        synchronized (x) {
            if (x.start != start) { x.prev = (start - x.start == w) ? x.curr : 0; x.curr = 0; x.start = start; }
            double est = x.prev * (1.0 - (double) (now - start) / w) + x.curr;
            if (est + 1 <= limit) { x.curr++; return new Decision(true, 0); }
            return new Decision(false, start + w - now);
        }
    }
}

// ───────────── 2. Plans and the Factory that turns a plan's limit into a strategy ─────────────
enum Algo { TOKEN_BUCKET, FIXED_WINDOW, SLIDING_LOG, SLIDING_COUNTER }
record PlanLimit(Algo algo, int limit, long windowMs) {}

class StrategyFactory {
    static RateLimitStrategy create(PlanLimit p, Clock c) {
        return switch (p.algo()) {
            case TOKEN_BUCKET -> new TokenBucket(p.limit(), p.windowMs(), c);
            case FIXED_WINDOW -> new FixedWindow(p.limit(), p.windowMs(), c);
            case SLIDING_LOG -> new SlidingWindowLog(p.limit(), p.windowMs(), c);
            case SLIDING_COUNTER -> new SlidingWindowCounter(p.limit(), p.windowMs(), c);
        };
    }
}

class Subscriptions {                                      // org -> plan; Observer: listeners hear about changes
    private final Map<String, String> planByOrg = new ConcurrentHashMap<>();
    private final List<Consumer<String>> listeners = new CopyOnWriteArrayList<>();
    String planOf(String org) { return planByOrg.getOrDefault(org, "FREE"); }
    void onChange(Consumer<String> l) { listeners.add(l); }
    void setPlan(String org, String plan) { planByOrg.put(org, plan); listeners.forEach(l -> l.accept(org)); }
}

// ───────────── 3. RBAC: role -> permissions (deny by default). API keys get a subset. ─────────────
enum Role { OWNER, ADMIN, DEVELOPER, BILLING, VIEWER }

class Rbac {
    private static final Map<Role, Set<String>> PERMS = Map.of(
        Role.OWNER,     Set.of("api:call", "keys:create", "keys:read", "rules:write", "billing:manage", "usage:read"),
        Role.ADMIN,     Set.of("api:call", "keys:create", "keys:read", "rules:write", "usage:read"),
        Role.DEVELOPER, Set.of("api:call", "keys:create", "keys:read", "usage:read"),
        Role.BILLING,   Set.of("billing:manage", "usage:read"),
        Role.VIEWER,    Set.of("keys:read", "usage:read"));

    static boolean can(Role r, String perm) { return PERMS.getOrDefault(r, Set.of()).contains(perm); }
    /** A key can never be more powerful than the person who created it. */
    static Set<String> keyScopes(Role creator, Set<String> requested) {
        Set<String> s = new HashSet<>(requested); s.retainAll(PERMS.getOrDefault(creator, Set.of())); return s;
    }
}

record ApiKeyInfo(String orgId, Set<String> scopes) {}

class ApiKeyStore {                                        // only the SHA-256 hash is stored, never the raw key
    private final Map<String, ApiKeyInfo> byHash = new ConcurrentHashMap<>();
    static String hash(String raw) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d);
        } catch (Exception e) { throw new IllegalStateException(e); }
    }
    String create(String orgId, Role creator, Set<String> requested) {
        String raw = "sk_" + UUID.randomUUID();            // shown to the user once
        byHash.put(hash(raw), new ApiKeyInfo(orgId, Rbac.keyScopes(creator, requested)));
        return raw;
    }
    Optional<ApiKeyInfo> find(String raw) { return Optional.ofNullable(byHash.get(hash(raw))); }
}

// ───────────── 4. Gateway = Chain of Responsibility: Auth -> Rbac -> RateLimit. First filter to answer stops the chain. ─────────────
record Response(int status, String body) {}
class Ctx { final String apiKey, endpoint; ApiKeyInfo key; Ctx(String k, String e) { apiKey = k; endpoint = e; } }
interface Filter { Response apply(Ctx ctx); }              // return null = "pass, ask the next filter"

class AuthFilter implements Filter {                       // fails closed: unknown key => 401
    private final ApiKeyStore keys; AuthFilter(ApiKeyStore k) { keys = k; }
    public Response apply(Ctx c) { c.key = keys.find(c.apiKey).orElse(null); return c.key == null ? new Response(401, "bad key") : null; }
}
class RbacFilter implements Filter {                       // fails closed: no scope => 403
    public Response apply(Ctx c) { return c.key.scopes().contains("api:call") ? null : new Response(403, "forbidden"); }
}
class RateLimitFilter implements Filter {                  // fails OPEN: if the limiter breaks, let the request through
    final AtomicInteger checks = new AtomicInteger();
    private final Subscriptions subs; private final Map<String, Map<String, PlanLimit>> catalog; private final Clock clock;
    private final ConcurrentHashMap<String, RateLimitStrategy> strategies = new ConcurrentHashMap<>();
    RateLimitFilter(Subscriptions s, Map<String, Map<String, PlanLimit>> cat, Clock c) { subs = s; catalog = cat; clock = c; }
    public Response apply(Ctx c) {
        checks.incrementAndGet();
        try {
            String org = c.key.orgId(), plan = subs.planOf(org);
            PlanLimit pl = catalog.get(plan).get(c.endpoint);
            if (pl == null) return null;                   // endpoint has no limit on this plan
            RateLimitStrategy s = strategies.computeIfAbsent(plan + ":" + c.endpoint, k -> StrategyFactory.create(pl, clock));
            Decision d = s.tryAcquire(org + ":" + c.endpoint);   // counted per org, so users in one org share the plan
            return d.allowed() ? null : new Response(429, "retry after " + d.retryAfterMs() + " ms");
        } catch (RuntimeException e) { return null; }
    }
}
class Gateway {
    private final List<Filter> chain;
    Gateway(Filter... f) { chain = List.of(f); }
    Response handle(String apiKey, String endpoint) {
        Ctx c = new Ctx(apiKey, endpoint);
        for (Filter f : chain) { Response r = f.apply(c); if (r != null) return r; }
        return new Response(200, "ok");
    }
}

// ───────────── 5. Payments: State machine + Adapter + idempotency + webhook dedup ─────────────
enum PayStatus {
    PENDING, SUCCEEDED, FAILED, REFUNDED;
    boolean canGoTo(PayStatus n) {
        return switch (this) { case PENDING -> n == SUCCEEDED || n == FAILED; case SUCCEEDED -> n == REFUNDED; default -> false; };
    }
}
class Payment {
    final String orgId, planId, idempotencyKey; final long amountCents;   // money as integer cents, never double
    String providerRef; private PayStatus status = PayStatus.PENDING;
    Payment(String o, String p, long a, String k) { orgId = o; planId = p; amountCents = a; idempotencyKey = k; }
    synchronized PayStatus status() { return status; }
    synchronized void moveTo(PayStatus n) { if (!status.canGoTo(n)) throw new IllegalStateException(status + " -> " + n); status = n; }
}
interface PaymentGateway { String charge(long amountCents, String idempotencyKey); }   // our own interface...
class FakeProviderAdapter implements PaymentGateway {                                  // ...one adapter per real provider
    final AtomicInteger realCharges = new AtomicInteger();
    private final Map<String, String> seen = new ConcurrentHashMap<>();
    public String charge(long cents, String idem) { return seen.computeIfAbsent(idem, k -> "pi_" + realCharges.incrementAndGet()); }
}
class Billing {
    private final PaymentGateway gw; private final Subscriptions subs;
    private final Map<String, Payment> byIdem = new ConcurrentHashMap<>(), byRef = new ConcurrentHashMap<>();
    private final Set<String> seenEvents = ConcurrentHashMap.newKeySet();
    Billing(PaymentGateway g, Subscriptions s) { gw = g; subs = s; }

    /** Same idempotency key => same payment, charged once (user double-clicks, client retries). */
    Payment startUpgrade(String org, String plan, long cents, String idem) {
        return byIdem.computeIfAbsent(idem, k -> {
            Payment p = new Payment(org, plan, cents, idem);
            p.providerRef = gw.charge(cents, idem); byRef.put(p.providerRef, p); return p;
        });
    }
    /** Provider calls us back. It retries, so the same event can arrive many times: apply each event id once. */
    void onWebhook(String eventId, String providerRef, boolean success) {
        if (!seenEvents.add(eventId)) return;
        Payment p = byRef.get(providerRef); if (p == null) return;
        p.moveTo(success ? PayStatus.SUCCEEDED : PayStatus.FAILED);
        if (success) subs.setPlan(p.orgId, p.planId);      // limits change only after money is confirmed
    }
}

// ───────────── Tests ─────────────
public class Platform {
    static class FakeClock implements Clock { long t = 1_000_000; public long now() { return t; } }
    static int allowed(RateLimitStrategy s, String k, int n) { int a = 0; for (int i = 0; i < n; i++) if (s.tryAcquire(k).allowed()) a++; return a; }

    public static void main(String[] args) throws Exception {
        FakeClock c = new FakeClock();

        // algorithms (5 per 1000 ms)
        TokenBucket tb = new TokenBucket(5, 1000, c);
        assert allowed(tb, "u", 8) == 5; c.t += 400; assert allowed(tb, "u", 5) == 2;
        c.t = 3_000_999; FixedWindow fw = new FixedWindow(5, 1000, c);
        int burst = allowed(fw, "u", 5); c.t += 2; burst += allowed(fw, "u", 5); assert burst == 10;   // edge burst
        c.t = 4_000_900; SlidingWindowLog sl = new SlidingWindowLog(5, 1000, c);
        assert allowed(sl, "u", 5) == 5; c.t = 4_001_100; assert allowed(sl, "u", 5) == 0;
        c.t = 5_000_900; SlidingWindowCounter sc = new SlidingWindowCounter(5, 1000, c);
        assert allowed(sc, "u", 5) == 5; c.t = 5_001_100; assert allowed(sc, "u", 5) < 5;

        // platform wiring
        c.t = 10_000_000;
        Map<String, Map<String, PlanLimit>> catalog = Map.of(
            "FREE", Map.of("/search", new PlanLimit(Algo.TOKEN_BUCKET, 3, 60_000)),
            "PRO",  Map.of("/search", new PlanLimit(Algo.TOKEN_BUCKET, 100, 60_000)));
        Subscriptions subs = new Subscriptions();
        AtomicInteger planChanges = new AtomicInteger(); subs.onChange(org -> planChanges.incrementAndGet());
        ApiKeyStore keys = new ApiKeyStore();
        RateLimitFilter limiter = new RateLimitFilter(subs, catalog, c);
        Gateway gw = new Gateway(new AuthFilter(keys), new RbacFilter(), limiter);
        FakeProviderAdapter provider = new FakeProviderAdapter();
        Billing billing = new Billing(provider, subs);

        // RBAC: key scopes are capped by the creator's role
        String dev = keys.create("org1", Role.DEVELOPER, Set.of("api:call", "billing:manage"));
        assert keys.find(dev).get().scopes().equals(Set.of("api:call"));            // billing:manage stripped
        String viewer = keys.create("org1", Role.VIEWER, Set.of("api:call", "keys:read"));
        assert Rbac.can(Role.OWNER, "billing:manage") && !Rbac.can(Role.DEVELOPER, "billing:manage");
        assert !Rbac.can(Role.VIEWER, "api:call");

        // chain order: 401 and 403 are decided before the limiter is ever touched
        assert gw.handle("bogus", "/search").status() == 401;
        assert gw.handle(viewer, "/search").status() == 403;
        assert limiter.checks.get() == 0;

        // free plan: 3 per minute, then 429 with a retry hint
        for (int i = 0; i < 3; i++) assert gw.handle(dev, "/search").status() == 200;
        Response r = gw.handle(dev, "/search"); assert r.status() == 429 && r.body().startsWith("retry after");

        // payment: double-click charges once; limits do not change until the webhook confirms success
        Payment p = billing.startUpgrade("org1", "PRO", 4900, "idem-1");
        assert billing.startUpgrade("org1", "PRO", 4900, "idem-1") == p && provider.realCharges.get() == 1;
        assert gw.handle(dev, "/search").status() == 429 && subs.planOf("org1").equals("FREE");
        billing.onWebhook("evt-1", p.providerRef, true);
        billing.onWebhook("evt-1", p.providerRef, true);                            // provider retry: ignored
        assert planChanges.get() == 1 && p.status() == PayStatus.SUCCEEDED && subs.planOf("org1").equals("PRO");
        assert gw.handle(dev, "/search").status() == 200;                           // new plan, new limit

        // failed payment: plan unchanged, and a dead payment cannot be revived
        Payment p2 = billing.startUpgrade("org2", "PRO", 4900, "idem-2");
        billing.onWebhook("evt-2", p2.providerRef, false);
        assert p2.status() == PayStatus.FAILED && subs.planOf("org2").equals("FREE");
        try { p2.moveTo(PayStatus.SUCCEEDED); assert false; } catch (IllegalStateException expected) { }

        // limiter failure => fail open (plan missing from catalog throws inside the limiter)
        String k4 = keys.create("org4", Role.OWNER, Set.of("api:call")); subs.setPlan("org4", "MISSING");
        assert gw.handle(k4, "/search").status() == 200;

        // concurrency: 8 threads, one org, PRO limit 100 => exactly 100 pass
        String k3 = keys.create("org3", Role.OWNER, Set.of("api:call")); subs.setPlan("org3", "PRO");
        AtomicInteger ok = new AtomicInteger(); ExecutorService pool = Executors.newFixedThreadPool(8); List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < 8; i++) fs.add(pool.submit(() -> { for (int j = 0; j < 1000; j++) if (gw.handle(k3, "/search").status() == 200) ok.incrementAndGet(); }));
        for (Future<?> f : fs) f.get(); pool.shutdown();
        assert ok.get() == 100 : ok.get();

        System.out.println("ALL OK");
    }
}
```

**Why this is safe:**

- The lock is **per key**, so different users never block each other. One global lock would queue every request in the system.
- `computeIfAbsent` creates each user's state exactly once.
- Checks are ordered so 401 and 403 are decided **before the limiter is touched**, and the limiter fails open while auth fails closed.
- Money moves first: the plan changes only inside `onWebhook`, after the state machine allows `PENDING to SUCCEEDED`, and each event id is applied once.
- In production the same read-decide-write logic is the Lua script in section 5; the in-memory version is what an LLD round expects, and a `RedisTokenBucket` plugs in behind the same `RateLimitStrategy` interface.

**What the tests prove:** burst and refill behave as described; the fixed-window edge burst really happens (10 in 2 ms against 5/s); a Developer's key loses `billing:manage`; unknown key gives 401 and Viewer key gives 403 without calling the limiter; Free plan allows 3 then 429; a double-clicked upgrade charges once; the plan does not change until the webhook; a duplicate webhook applies once; a failed payment leaves the plan alone and cannot be revived; a broken limiter fails open; 8 threads on one org let exactly 100 through.

**Known shortcuts:** idle users are never evicted from the maps (Redis TTL does it in production); an upgrade starts a fresh bucket because strategies are cached per plan; the Lua script and SQL indexes were **not executed** here (the Java was); signature verification and dunning are described, not coded.

**Easy extensions:** a new algorithm (one class plus one `case`); cost-weighted requests (`tryAcquire(key, cost)`); several limits at once (run every check, deny if any denies); queue instead of reject (leaky bucket with a bounded queue); custom roles; a new provider (one adapter).

---

## 14. Interview cheat sheet

**HLD order:** requirements, numbers, entities, architecture, APIs, algorithm and atomicity fix, payments, caching, platform limits, indexes, sharding, failures, RBAC.
**LLD order:** requirements, entities, relations, patterns, core code, concurrency, extensions.

| Question | Short answer |
| --- | --- |
| Which algorithm? | Token bucket by default (bursts OK, O(1)); sliding counter for strict caps; sliding log for tiny limits |
| How do you avoid the double-count race? | Redis Lua script: read, refill, decrement, write in one atomic step, using Redis's clock |
| Where does it live? | Gateway middleware with Redis state: cheapest place to reject, one policy |
| Redis dies? | Fail open and alert; auth and RBAC fail closed; login/OTP fail closed |
| How do you scale Redis? | Shard by key hash (consistent hashing), replicas, local token batches, sub-counters for global keys |
| Why cache and how do you invalidate? | 70k/s cannot hit Postgres; memory, then Redis, then DB; TTL plus pub/sub events |
| Shard key for Postgres? | `org_id`: the tenant's data stays together |
| Limit vs quota? | Limit: short window, Redis, may be inexact. Quota: monthly, from usage rollups, drives billing |
| Double charge or duplicate webhook? | Idempotency key and unique `provider_ref`; event id dedupe |
| When does the plan change? | Only after a verified, deduplicated success webhook |
| Failed payments? | Retries, grace period, downgrade to Free limits |
| Who can create a key with which scopes? | Anyone with `keys:create`, capped to their own permissions |
| Why check RBAC before the limiter? | Unauthorized traffic must not burn quota |

**Golden rules:** state assumptions, start simple and add depth when asked, explain the trade-off behind every choice (every decision above has a cost), and practise the 2-minute story: "gateway chain, Redis Lua token bucket, cached plans, webhook-confirmed upgrades". Similar problems: API gateway, login throttling, ticket booking (seat holds), notification throttling.
