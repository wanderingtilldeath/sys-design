# Design a Notification System (HLD + LLD)

Email, SMS, push and in-app messages for OTPs, order updates and marketing. The hard parts are not sending a message: they are **never losing one, never sending one twice, never letting a marketing blast delay an OTP, and never annoying the user**.

## 1. Requirements and scope

| | Details |
| --- | --- |
| **Functional** | Services send a notification by user and category (OTP, ORDER, MARKETING). Channels: email, SMS, push, in-app. Templates with variables. User preferences (opt out per category and channel), quiet hours. Schedule for later. Campaigns to millions of users. Track status (sent, delivered, failed). Retry failures. Unsubscribe link. |
| **Non-functional** | **OTP delivered in seconds even during a campaign** (priority isolation). **No lost notifications** (at-least-once). **No duplicates** (idempotent). Provider outage must not stop delivery (failover). Respect provider rate limits. Scale for spikes. Secure and auditable. |
| **Out of scope** (say it aloud) | Writing the message content, A/B testing, rich analytics, building our own SMTP or SMS gateway. |
| **Numbers** | 10M daily users x 5 notifications = **50M per day**, about 580 per second on average. A campaign to 10M users in 10 minutes is about **17k per second**. Storage: 50M x 1 KB = about 50 GB per day (keep 30 to 90 days hot, then archive). **SMS costs real money per message**, so cost is a design input. The problem is **throughput isolation and reliability**, not storage. |

---

# PART A: HLD

## 2. Entities and relationships

```mermaid
erDiagram
  USER ||--o{ DEVICE : owns
  USER ||--o{ PREFERENCE : sets
  USER ||--o{ NOTIFICATION : receives
  TEMPLATE ||--o{ NOTIFICATION : "rendered for"
  NOTIFICATION ||--o{ DELIVERY : "sent as"
  DELIVERY }o--|| PROVIDER : "handled by"
  CAMPAIGN ||--o{ NOTIFICATION : "fans out to"
  USER ||--o{ INBOX_ITEM : reads
  NOTIFICATION ||--o{ INBOX_ITEM : "shown as"
  API_CLIENT ||--o{ NOTIFICATION : sends
  ADMIN_USER ||--o{ USER_ROLE : has
  ROLE ||--o{ USER_ROLE : "given via"
  ROLE ||--o{ ROLE_PERMISSION : grants
  PERMISSION ||--o{ ROLE_PERMISSION : "granted via"
  ADMIN_USER ||--o{ CAMPAIGN : creates
```

| Entity | Key fields | Notes |
| --- | --- | --- |
| **user** | id, name, email, phone, timezone, quiet_start, quiet_end | Contact data is PII: encrypt at rest. |
| **device** | id, user_id, push_token (unique), platform, last_seen | One user, many devices. Tokens die: delete on provider "invalid token" feedback. |
| **preference** | PK (user_id, category, channel), enabled | Opt-outs. Mandatory categories (OTP) ignore it. |
| **template** | id, category, channel, locale, **version**, body, status (DRAFT / PUBLISHED) | Versioned so a bad edit can roll back. Variables as `{{name}}`. |
| **notification** | id, user_id, category, priority, template_id, vars, **idempotency_key** (unique), scheduled_at, expires_at, campaign_id, created_at | One request. Expands to one delivery per channel. |
| **delivery** | PK (notification_id, channel), status, attempts, next_attempt_at, provider_id, provider_msg_id, error | One notification on one channel. The unit that is retried. |
| **provider** | id, channel, name, priority, enabled, rate_limit | SES, SendGrid, Twilio, FCM, APNs. Priority order drives failover. |
| **campaign** | id, template_id, segment, schedule, status, created_by, approved_by | Bulk send. Needs approval above a size (maker-checker). |
| **inbox_item** | user_id, notification_id, read_at | The in-app channel is just a table plus a WebSocket push. |
| **api_client** | id, name, key_hash, scopes[] | Internal services that call us. |
| **admin_user, role, permission, role_permission, user_role** | | RBAC for the dashboard (section 9). |
| **audit_log** | actor, action, entity, entity_id, time | Template publishes, campaign approvals, DLQ replays. |

`notification` is *what we were asked to send*; `delivery` is *an attempt on a channel*. Retries, failover and status all live on the delivery. Mixing the two is the common mistake.

**Delivery lifecycle** (the code implements up to SENT; DELIVERED and BOUNCED arrive from provider callbacks):

```mermaid
stateDiagram-v2
  direction LR
  [*] --> QUEUED
  QUEUED --> SENDING : worker claims
  SENDING --> SENT : provider accepted
  SENDING --> QUEUED : transient error, retry with backoff
  SENDING --> FAILED : permanent error
  SENDING --> DEAD : retries exhausted
  SENT --> DELIVERED : provider callback
  SENT --> BOUNCED : provider callback
```

## 3. Architecture

```mermaid
flowchart LR
  P["Producers - Order, Auth, Campaign"] --> API["Notification API - auth, validate, idempotency"]
  API --> DB[("Postgres - notification, delivery, outbox")]
  DB -.->|outbox relay| K1[["Kafka - critical, transactional, bulk"]]
  K1 --> RT["Router - dedupe, preferences, limits, render"]
  RT --> K2[["Kafka - email, sms, push, inapp"]]
  K2 --> W["Channel workers"]
  W --> PR["Providers - SES, SendGrid, Twilio, FCM, APNs"]
  PR -.->|callbacks| ST["Status service"]
  ST --> DB
  W -.->|retries exhausted| DLQ[["Dead letter queue"]]
  SCH["Scheduler - delayed and retry"] --> K1
  CMP["Campaign service - batched fan-out"] --> K1
  RT --> R[("Redis - preferences, dedupe, counters")]
  W --> R
  W --> IN["In-app inbox - DB and WebSocket"]
```

| Component | Job | Why |
| --- | --- | --- |
| Notification API | Authenticate the caller, validate, **check the idempotency key**, store, return 202 | The caller never waits for the actual send. |
| Postgres + **outbox** | Save the notification and an "event to publish" row in one transaction. A relay then publishes to Kafka. | Without this, a crash between "saved" and "queued" loses the notification. |
| Kafka, **one topic per priority** | critical (OTP), transactional (orders), bulk (campaigns) | A 10M-user blast sits in `bulk`; OTP workers never see it. Separate consumer groups, separate scaling. |
| Router | Dedupe, preferences, quiet hours, per-user limits, render template, pick channels | All the "should we send this?" logic in one stage. |
| Channel topics + workers | Email, SMS, push, in-app, each scaled on its own queue lag | Each channel has different speed and provider limits. |
| Provider adapters | One per provider, with failover and circuit breaker | Hide provider differences. |
| Status service | Provider callbacks (delivered, bounced, invalid token) update delivery rows | Truth about what the user got. |
| Scheduler | Releases delayed notifications and retries at the right time | Delay queue or a "next_attempt_at" scan. |
| Campaign service | Reads a segment in batches and feeds `bulk` at a controlled rate | A campaign must never load 10M users in one go. |
| DLQ | Deliveries that exhausted retries | Alert, inspect, replay. Nothing is silently dropped. |

## 4. Key APIs

| API | Who | Notes |
| --- | --- | --- |
| `POST /v1/notifications` {userId, category, vars, scheduledAt?}, header Idempotency-Key | Service (API key) | Returns **202** and the id. Same key returns the same id. |
| `GET /v1/notifications/{id}` | Service, Support | Status per channel |
| `GET / PUT /v1/users/{id}/preferences` | The user (own), Support | Opt out per category and channel |
| `GET /unsubscribe?token=` | Anyone with a signed token | One-click unsubscribe, token is an HMAC so it cannot be forged |
| `POST /v1/campaigns`, `POST /v1/campaigns/{id}/approve` | Marketer, Campaign Manager | Maker-checker |
| `PUT /admin/templates/{id}`, `POST .../publish` | Template Editor | Versioned |
| `POST /v1/providers/{name}/webhook` | Provider only | Signature verified |
| `GET /me/inbox`, `POST /me/inbox/{id}/read` | The user (own) | In-app channel |
| `POST /admin/dlq/replay` | Super Admin | Audited |

## 5. Core flow and the hard parts

**Flow:**
1. Producer calls the API. We validate, check the idempotency key, and in **one transaction** insert the notification and an outbox row. Return 202.
2. The relay publishes to the Kafka topic for the notification's **priority**, keyed by `user_id`.
3. The Router consumes: dedupe check, preferences (opt-out), per-user rate limit, quiet hours (**defer, do not drop**), render the template, create one delivery per channel.
4. Channel workers claim a delivery and call the provider through the failover sender.
5. Success marks it SENT; provider callbacks later set DELIVERED or BOUNCED. Transient errors reschedule with backoff; permanent errors mark FAILED; exhausted retries go to the DLQ.

**Hard part 1: priority isolation.** One shared queue means a marketing campaign delays OTPs. Fix: separate topics and consumer groups per priority, and workers that serve critical first. Marketing may wait hours; an OTP may not wait seconds. OTPs also carry `expires_at`: after about 60 s a late OTP is useless, so drop it instead of sending.

**Hard part 2: no loss, no duplicates.**

| Option | Verdict |
| --- | --- |
| **Outbox + at-least-once consumers + idempotent send** | Recommended. Nothing is lost; duplicates are neutralised by keys. |
| Idempotency key at the API (unique index) | Needed. Caller retries never create a second notification. |
| **Delivery id as the provider's idempotency key** | Needed. A worker that sent, crashed, and retried does not send twice (if the provider supports keys). |
| Exactly-once Kafka transactions | Does not help: the side effect (sending an SMS) is outside Kafka. |
| Mark SENT before sending | Wrong: a crash then loses the message. Send first, mark after, and accept a tiny duplicate window for providers without keys. |

**Hard part 3: retries.** Retry only what can succeed later.

| Error | Action |
| --- | --- |
| Timeout, 5xx, provider says 429 | **Transient**: retry with exponential backoff (1 s, 2 s, 4 s, capped) plus random jitter so retries do not arrive in a herd. Honour `Retry-After`. |
| Invalid number or address, hard bounce | **Permanent**: mark FAILED, never retry. If a push token is invalid, delete the device. |
| Retries exhausted (say 5) | Mark DEAD, put in the DLQ, alert. |

**Hard part 4: provider failure.** Each channel has an ordered list of providers. After N consecutive failures a **circuit breaker** opens and traffic goes straight to the backup; after a cooldown one trial request tests the primary. Channel fallback for critical messages is also possible (push failed, try SMS), but SMS costs money, so it is a policy choice.

**Hard part 5: backpressure.** Providers cap your send rate. A token bucket per provider (see the rate-limiter problem) holds workers back; the excess waits in Kafka, which is exactly what a queue is for. Scale workers on consumer lag.

## 6. Cost and billing

- SMS and some email plans are **paid per message**, so cost control is part of the design: prefer push and email, use SMS only where required (OTP) or as a fallback for critical messages, and route to the cheapest healthy provider.
- **Per-client budgets:** each `api_client` has a daily message and spend cap, counted from delivery events; over budget returns 429 and alerts. This also stops a buggy caller from sending 5M SMS.
- **SMS pumping fraud:** attackers trigger OTPs to premium-rate numbers. Limit OTPs per phone and per IP, restrict countries, alert on cost spikes.
- **Billing other teams:** `usage` is rolled up per client and channel from delivery events (same pattern as the usage metering in the rate-limiter problem).
- **Payment receipts** are just a producer: the payment webhook writes the outbox row in the same transaction as the payment update, so a receipt is never lost and never sent twice.

## 7. Caching, rate limiting, indexes, sharding

| Data | Strategy |
| --- | --- |
| Preferences | Redis hash per user, written through on update, TTL about 1 hour. Read on every send, so it must be fast. |
| Templates | In-memory per worker, key includes **version**, TTL about 5 min, evicted on publish |
| Device tokens, timezone | Redis, TTL about 1 hour |
| Dedupe keys | Redis `SET key NX EX 86400` as a fast path; the **database unique index is the truth** |
| Provider health and limits | In memory, refreshed by the circuit breaker and config pub/sub |

**Rate limits** (token buckets; the algorithm is in the rate-limiter problem)

| Scope | Example limit |
| --- | --- |
| API caller | Per client, per minute, at the API |
| Per user and category | Marketing 2 per day, OTP 5 per 10 min per phone |
| Per provider | Match the provider's allowed rate; excess waits in the queue |
| Per campaign | Send rate cap so downstream and providers are not flooded |
| Per client budget | Daily message and spend cap |

**Indexes** (only for real queries)

| Table | Index | Query it serves |
| --- | --- | --- |
| notification | unique (idempotency_key) | Duplicate-request safety |
| notification | (user_id, created_at DESC) | "Notifications for this user", support lookup |
| delivery | PK (notification_id, channel) | Status per channel |
| delivery | (next_attempt_at) where status = QUEUED | Scheduler finds due retries fast (partial index) |
| delivery | (status, updated_at) where status in (SENDING) | Find deliveries stuck because a worker died |
| delivery | (provider_id, provider_msg_id) | Match provider callbacks |
| preference | PK (user_id, category, channel) | Preference check |
| device | unique (push_token), (user_id) | Dedupe tokens, list a user's devices |
| template | (category, channel, locale, version DESC) | Latest published version |
| inbox_item | (user_id, read_at, created_at DESC) | Inbox and unread count |
| campaign | (status, schedule) | Scheduler |

**Sharding and scaling**

- **Kafka:** partition by `user_id`. Per-user order is kept, and load spreads evenly. Add partitions and consumers to scale; scale each priority and channel group on its own lag.
- **Database:** shard by `user_id` (a user's notifications and preferences live together); partition `notification` and `delivery` **by time** so retention is a cheap partition drop and old data moves to cold storage.
- **Redis:** shard by key hash (consistent hashing), replicas for failover.
- **Campaign fan-out:** read the segment in **batches by user id range** and publish at the campaign's rate; never load all users in memory.
- **Multi-region:** deploy workers near the providers' regions; users' home region owns their data.

## 8. What if...? (all failures in one place)

| Situation | Handling |
| --- | --- |
| Caller retries the same request | Idempotency key: same notification id back, nothing new queued |
| Crash after saving but before queueing | Outbox row is in the same transaction; the relay publishes it later |
| Worker crashes after sending, before marking SENT | Retry sends again with the same provider key; providers dedupe. Without keys: rare duplicate, accepted |
| Worker dies mid-send | Delivery stuck in SENDING; a sweeper requeues those older than a timeout |
| Two workers pick the same delivery | The claim is an atomic compare-and-set; only one proceeds |
| Provider timeout or 5xx | Retry with backoff and jitter |
| Provider fully down | Circuit breaker opens, backup provider takes over, probe after cooldown |
| Invalid number or token | FAILED, no retry; remove the dead device |
| Retries exhausted | DEAD, DLQ, alert, replay tool after the cause is fixed |
| Marketing blast | Separate `bulk` topic; OTP workers unaffected; per-campaign rate cap |
| User in quiet hours | Marketing deferred to the end of quiet hours; OTP and mandatory messages go now |
| User opted out | Suppressed and logged; mandatory categories still go |
| Late OTP | `expires_at` passed: drop it, do not send |
| Template variable missing | Reject at the API with 400, before anything is queued |
| Provider callback lost | Status stays SENT; a reconciliation job queries the provider for old SENT rows |
| Redis down | Fall back to the database for preferences and dedupe (slower); rate limits fail open except for OTP abuse limits |
| Kafka lag grows | Autoscale workers; alert on lag per priority |

## 9. Security and RBAC

**Authentication:** internal services use API keys or JWT over mTLS; admins use SSO with MFA; users reach unsubscribe and inbox with signed tokens or their session.

**Authorization (RBAC):** `admin_user -> role -> permissions`, deny by default.

| Permission | Service | Marketer | Campaign Manager | Template Editor | Support | Super Admin |
| --- | --- | --- | --- | --- | --- | --- |
| Send transactional | Yes | No | No | No | No | Yes |
| Create campaign | No | Yes | Yes | No | No | Yes |
| **Approve campaign** | No | **No** | Yes | No | No | Yes |
| Edit / publish templates | No | No | No | Yes | No | Yes |
| View delivery status | Own | Own campaigns | Yes | No | Yes | Yes |
| Manage providers and limits | No | No | No | No | No | Yes |
| Replay DLQ | No | No | No | No | No | Yes |

- **Maker-checker:** the person who creates a large campaign cannot approve it.
- **Ownership checks:** a Marketer sees only their own campaigns; a service sees only notifications it sent.
- **Users edit only their own preferences.** Unsubscribe links carry an HMAC token.
- **Content safety:** escape variables in HTML emails (injection), SPF, DKIM and DMARC for email deliverability, encrypt PII, mask phone numbers in logs.
- **Audit log** for template publishes, campaign approvals, provider changes, replays.

---

# PART B: LLD

## 10. Approach

Clarify requirements, list **nouns as classes** (Notification, Delivery, Provider, Template, Preferences, Worker) and **verbs as methods** (send, render, claim, retry), draw relations (section 2), choose patterns, code the core flow, discuss concurrency. The core flow here is: **request in, rules, deliveries out; worker sends, retries, dead-letters.**

## 11. Class design

```mermaid
classDiagram
  class NotificationService {
    +send(request) NotificationResult
  }
  class Delivery {
    +claim() boolean
    +finish(status, msgId, err) void
    +requeue(at, err) void
  }
  class Worker {
    +runDue() int
    +process(delivery) void
    +onFinished(listener) void
  }
  class RetryPolicy {
    +delayMs(attempt) long
  }
  class Sender {
    <<interface>>
    +send(to, body, idempotencyKey) String
  }
  class FailoverSender {
    +send(to, body, key) String
  }
  class CircuitBreaker {
    +allow() boolean
    +success() void
    +failure() void
  }
  class Templates {
    +render(category, channel, vars) String
  }
  class Preferences {
    +optedOut(user, category, channel) boolean
    +quietUntil(user, now) long
  }
  NotificationService --> Templates : renders with
  NotificationService --> Preferences : checks
  NotificationService --> Delivery : creates
  Worker --> NotificationService : reads queue
  Worker --> Sender : sends via
  Worker --> RetryPolicy : backoff
  Sender <|.. FakeProvider
  Sender <|.. FailoverSender
  FailoverSender --> CircuitBreaker : one per provider
  FailoverSender o-- Sender : primary and backups
```

Domain classes mirror section 2. Real systems add repositories so business code contains no SQL; the code below uses in-memory structures (a `PriorityBlockingQueue` stands in for Kafka).

## 12. Design patterns

| Pattern | Problem it solves | Where here |
| --- | --- | --- |
| **Strategy** | Many ways to do one thing, chosen at runtime | `Sender` per channel and provider; `RetryPolicy` (backoff and jitter) |
| **Adapter** | Third-party APIs differ | Each real provider (SES, Twilio, FCM) gets a `Sender` adapter; `FakeProvider` is the test one |
| **Decorator / Composite** | Add behaviour around an interface without callers knowing | `FailoverSender` is itself a `Sender` that wraps several providers |
| **State** | Only some status changes are legal | `Delivery`: QUEUED, SENDING, SENT, FAILED, DEAD. `claim()` and `finish()` enforce the transitions; the circuit breaker is the same idea (closed, open, half-open) |
| **Observer** | One event, many reactions | `Worker.onFinished` notifies analytics, the status API, billing, without the worker knowing them |
| **Chain of Responsibility** | A request passes several checks; each can stop it | Opt-out, rate limit, quiet hours, render. In production each is a router stage; in the code they are sequential steps inside `create()` to stay short |
| **Template / outbox** | Reliable publish | Described in the HLD; not coded |

In an interview, name the pattern, say the problem it solves, and show the 5-line version. Do not force a pattern where none fits.

## 13. Core code

Java 17. Compiled and run with `java -ea`; every assertion passes.

```java
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;

interface Clock { long now(); }                                  // epoch millis; tests use a fake

// ───────────── Vocabulary ─────────────
enum Channel { EMAIL, SMS, PUSH, IN_APP }
enum Priority { CRITICAL, TRANSACTIONAL, BULK }                 // lower ordinal = served first
enum Category {                                                  // category decides priority and which rules apply
    OTP(Priority.CRITICAL, true, false),                         // mandatory: ignores opt-outs and quiet hours
    ORDER(Priority.TRANSACTIONAL, false, false),
    MARKETING(Priority.BULK, false, true);                       // respects opt-outs and quiet hours
    final Priority priority; final boolean mandatory, quietHours;
    Category(Priority p, boolean m, boolean q) { priority = p; mandatory = m; quietHours = q; }
}
record User(String id, String name, String email, String phone, String pushToken, int tzOffsetHours) {}
record SendRequest(String idempotencyKey, String userId, Category category, Map<String, String> vars) {}
record NotificationResult(String id, List<Delivery> deliveries, List<String> suppressed) {}

class TransientFailure extends RuntimeException { TransientFailure(String m) { super(m); } }   // retry later
class PermanentFailure extends RuntimeException { PermanentFailure(String m) { super(m); } }   // never retry (bad number)

// ───────────── Delivery: one notification on one channel. State machine + claim for exactly-one worker ─────────────
enum DStatus { QUEUED, SENDING, SENT, FAILED, DEAD }
class Delivery {
    final String id, notificationId, userId, to, body; final Channel channel; final Category category;
    int attempts; long nextAttemptAt; String providerMsgId, lastError;
    private DStatus status = DStatus.QUEUED;
    Delivery(String id, String nid, String user, Channel ch, Category cat, String to, String body, long at) {
        this.id = id; notificationId = nid; userId = user; channel = ch; category = cat; this.to = to; this.body = body; nextAttemptAt = at;
    }
    synchronized DStatus status() { return status; }
    synchronized boolean claim() { if (status != DStatus.QUEUED) return false; status = DStatus.SENDING; attempts++; return true; }
    synchronized void finish(DStatus s, String msgId, String err) {
        if (status != DStatus.SENDING) throw new IllegalStateException(status + " -> " + s);
        status = s; providerMsgId = msgId; lastError = err;
    }
    synchronized void requeue(long at, String err) { status = DStatus.QUEUED; nextAttemptAt = at; lastError = err; }
}

// ───────────── Providers (Strategy + Adapter) ─────────────
interface Sender { String send(String to, String body, String idempotencyKey); }

class FakeProvider implements Sender {                            // stands in for SES / Twilio / FCM
    final String name; volatile boolean down; final AtomicInteger attempts = new AtomicInteger(), realSends = new AtomicInteger();
    private final Deque<RuntimeException> script = new ConcurrentLinkedDeque<>();
    private final Map<String, String> byKey = new ConcurrentHashMap<>();
    FakeProvider(String name) { this.name = name; }
    void failNext(RuntimeException... e) { script.addAll(Arrays.asList(e)); }
    public String send(String to, String body, String key) {
        attempts.incrementAndGet();
        if (down) throw new TransientFailure(name + " down");
        RuntimeException e = script.poll(); if (e != null) throw e;
        if (to.startsWith("bad")) throw new PermanentFailure("invalid address " + to);
        return byKey.computeIfAbsent(key, k -> name + "-" + realSends.incrementAndGet());   // same key twice = one real send
    }
}

class CircuitBreaker {                                           // CLOSED -> OPEN after N failures -> one trial after cooldown
    private final int threshold; private final long cooldownMs; private final Clock clock;
    private int failures; private long openUntil;
    CircuitBreaker(int threshold, long cooldownMs, Clock c) { this.threshold = threshold; this.cooldownMs = cooldownMs; clock = c; }
    synchronized boolean allow() { return failures < threshold || clock.now() >= openUntil; }
    synchronized void success() { failures = 0; }
    synchronized void failure() { if (++failures >= threshold) openUntil = clock.now() + cooldownMs; }
}

class FailoverSender implements Sender {                         // primary, then backups; skips providers whose breaker is open
    private final List<Sender> providers; private final List<CircuitBreaker> breakers;
    FailoverSender(List<Sender> p, List<CircuitBreaker> b) { providers = p; breakers = b; }
    public String send(String to, String body, String key) {
        for (int i = 0; i < providers.size(); i++) {
            if (!breakers.get(i).allow()) continue;
            try { String id = providers.get(i).send(to, body, key); breakers.get(i).success(); return id; }
            catch (TransientFailure e) { breakers.get(i).failure(); }          // try the next provider
        }                                                                      // PermanentFailure is not caught: bad number is bad everywhere
        throw new TransientFailure("all providers failed");
    }
}

// ───────────── Rules: per-user limit (the token bucket from the rate-limiter problem) and preferences ─────────────
class TokenBucket {
    private static class B { double tokens; long last; }
    private final int cap; private final double perMs; private final Clock clock; private final ConcurrentHashMap<String, B> m = new ConcurrentHashMap<>();
    TokenBucket(int limit, long windowMs, Clock c) { cap = limit; perMs = (double) limit / windowMs; clock = c; }
    boolean tryAcquire(String key) {
        long now = clock.now();
        B b = m.computeIfAbsent(key, k -> { B x = new B(); x.tokens = cap; x.last = now; return x; });
        synchronized (b) { b.tokens = Math.min(cap, b.tokens + (now - b.last) * perMs); b.last = now; if (b.tokens < 1) return false; b.tokens--; return true; }
    }
}

class Preferences {
    private final Set<String> optOut = ConcurrentHashMap.newKeySet();
    void optOut(String user, Category c, Channel ch) { optOut.add(user + "|" + c + "|" + ch); }
    boolean optedOut(String user, Category c, Channel ch) { return optOut.contains(user + "|" + c + "|" + ch); }
    /** Quiet hours are 22:00-08:00 in the user's local time. Returns the time they end, or `now` if not quiet. */
    long quietUntil(User u, long now) {
        long hourMs = 3_600_000L; int h = (int) ((((now / hourMs) + u.tzOffsetHours()) % 24 + 24) % 24);
        if (h >= 22) return now - now % hourMs + (24 - h + 8) * hourMs;
        if (h < 8) return now - now % hourMs + (8 - h) * hourMs;
        return now;
    }
}

class Templates {                                                // "Hi {{name}}": missing variable fails fast
    private final Map<String, String> t = new HashMap<>();
    void put(Category c, Channel ch, String text) { t.put(c + ":" + ch, text); }
    boolean has(Category c, Channel ch) { return t.containsKey(c + ":" + ch); }
    String render(Category c, Channel ch, Map<String, String> vars) {
        String out = t.get(c + ":" + ch);
        for (var m = java.util.regex.Pattern.compile("\\{\\{(\\w+)}}").matcher(out); m.find(); ) {
            if (!vars.containsKey(m.group(1))) throw new IllegalArgumentException("missing variable " + m.group(1));
        }
        for (var e : vars.entrySet()) out = out.replace("{{" + e.getKey() + "}}", e.getValue());
        return out;
    }
}

// ───────────── Service: validate -> dedupe -> apply rules -> create deliveries -> enqueue ─────────────
class NotificationService {
    final PriorityBlockingQueue<Delivery> queue = new PriorityBlockingQueue<>(64, Comparator.comparing((Delivery d) -> d.category.priority)
            .thenComparingLong(d -> d.nextAttemptAt).thenComparing(d -> d.id));
    private final Clock clock; private final Map<String, User> users; private final Preferences prefs; private final Templates templates;
    private final TokenBucket marketingLimit; private final Map<Category, List<Channel>> channels;
    private final ConcurrentHashMap<String, NotificationResult> byKey = new ConcurrentHashMap<>();   // idempotency (a unique index in the DB)
    private final AtomicInteger ids = new AtomicInteger();

    NotificationService(Clock c, Map<String, User> u, Preferences p, Templates t, Map<Category, List<Channel>> ch) {
        clock = c; users = u; prefs = p; templates = t; channels = ch; marketingLimit = new TokenBucket(2, 86_400_000L, c);
    }

    NotificationResult send(SendRequest r) {
        return byKey.computeIfAbsent(r.idempotencyKey(), k -> create(r));       // same key again => same result, nothing new queued
    }

    private NotificationResult create(SendRequest r) {
        User u = users.get(r.userId()); if (u == null) throw new IllegalArgumentException("unknown user");
        String nid = "n" + ids.incrementAndGet(); long now = clock.now();
        List<Delivery> out = new ArrayList<>(); List<String> suppressed = new ArrayList<>();
        if (r.category() == Category.MARKETING && !marketingLimit.tryAcquire(u.id())) {
            return new NotificationResult(nid, out, List.of("RATE_LIMITED"));
        }
        for (Channel ch : channels.get(r.category())) {
            if (!r.category().mandatory && prefs.optedOut(u.id(), r.category(), ch)) { suppressed.add("OPTED_OUT:" + ch); continue; }
            String to = switch (ch) { case EMAIL -> u.email(); case SMS -> u.phone(); case PUSH -> u.pushToken(); case IN_APP -> u.id(); };
            if (to == null) { suppressed.add("NO_ADDRESS:" + ch); continue; }
            String body = templates.render(r.category(), ch, r.vars());
            long at = r.category().quietHours ? Math.max(now, prefs.quietUntil(u, now)) : now;   // defer, do not drop
            Delivery d = new Delivery(nid + "-" + ch, nid, u.id(), ch, r.category(), to, body, at);
            out.add(d); queue.add(d);
        }
        return new NotificationResult(nid, out, suppressed);
    }
}

// ───────────── Worker: send, retry with backoff, dead-letter. Safe if two workers grab the same delivery. ─────────────
class RetryPolicy {
    final int maxAttempts; private final long baseMs, capMs; private final LongUnaryOperator jitter;
    RetryPolicy(int max, long baseMs, long capMs, LongUnaryOperator jitter) { maxAttempts = max; this.baseMs = baseMs; this.capMs = capMs; this.jitter = jitter; }
    long delayMs(int attempt) { return jitter.applyAsLong(Math.min(capMs, baseMs << (attempt - 1))); }   // 1s, 2s, 4s ... capped
}

class Worker {
    final List<Delivery> deadLetter = new CopyOnWriteArrayList<>();
    private final NotificationService svc; private final Map<Channel, Sender> senders; private final RetryPolicy retry; private final Clock clock;
    private final List<Consumer<Delivery>> listeners = new CopyOnWriteArrayList<>();           // Observer: analytics, status API
    Worker(NotificationService s, Map<Channel, Sender> senders, RetryPolicy r, Clock c) { svc = s; this.senders = senders; retry = r; clock = c; }
    void onFinished(Consumer<Delivery> l) { listeners.add(l); }

    /** Take everything that is due, most important first. Not-yet-due items go back on the queue. */
    int runDue() {
        List<Delivery> all = new ArrayList<>(); svc.queue.drainTo(all);
        all.sort(Comparator.comparing((Delivery d) -> d.category.priority).thenComparingLong(d -> d.nextAttemptAt).thenComparing(d -> d.id));
        int n = 0;
        for (Delivery d : all) { if (d.nextAttemptAt > clock.now()) svc.queue.add(d); else { process(d); n++; } }
        return n;
    }

    void process(Delivery d) {
        if (!d.claim()) return;                                   // another worker already has it
        try {
            String msgId = senders.get(d.channel).send(d.to, d.body, d.id);   // d.id is the provider-side idempotency key
            d.finish(DStatus.SENT, msgId, null); done(d);
        } catch (PermanentFailure e) {
            d.finish(DStatus.FAILED, null, e.getMessage()); done(d);          // no retry
        } catch (TransientFailure e) {
            if (d.attempts >= retry.maxAttempts) { d.finish(DStatus.DEAD, null, e.getMessage()); deadLetter.add(d); done(d); }
            else { d.requeue(clock.now() + retry.delayMs(d.attempts), e.getMessage()); svc.queue.add(d); }
        }
    }
    private void done(Delivery d) { listeners.forEach(l -> l.accept(d)); }
}

// ───────────── Tests ─────────────
public class Notif {
    static class FakeClock implements Clock { long t; public long now() { return t; } }
    static final long H = 3_600_000L;

    static class Env {
        final FakeClock clock = new FakeClock(); final Preferences prefs = new Preferences();
        final FakeProvider sms = new FakeProvider("sms"), email = new FakeProvider("email"), push = new FakeProvider("push");
        final NotificationService svc; final Worker worker; final Map<Channel, Sender> senders = new EnumMap<>(Channel.class);
        Env() {
            clock.t = 12 * H;                                    // 12:00 UTC on day 0
            Map<String, User> users = Map.of(
                "u1", new User("u1", "Asha", "asha@x.com", "+911", "tok1", 0),
                "u2", new User("u2", "Ravi", "ravi@x.com", "+912", "tok2", 0),
                "u3", new User("u3", "Meera", "bad-meera@x.com", "+913", "tok3", 0));
            Templates t = new Templates();
            t.put(Category.OTP, Channel.SMS, "Hi {{name}}, your OTP is {{otp}}");
            t.put(Category.ORDER, Channel.EMAIL, "Order {{order}} confirmed"); t.put(Category.ORDER, Channel.PUSH, "Order {{order}} confirmed");
            t.put(Category.MARKETING, Channel.EMAIL, "{{name}}, 20% off today"); t.put(Category.MARKETING, Channel.PUSH, "20% off today");
            svc = new NotificationService(clock, users, prefs, t, Map.of(
                Category.OTP, List.of(Channel.SMS), Category.ORDER, List.of(Channel.EMAIL, Channel.PUSH), Category.MARKETING, List.of(Channel.EMAIL, Channel.PUSH)));
            senders.put(Channel.SMS, sms); senders.put(Channel.EMAIL, email); senders.put(Channel.PUSH, push);
            worker = new Worker(svc, senders, new RetryPolicy(3, 1000, 60_000, d -> d), clock);   // no jitter in tests
        }
        SendRequest req(String key, String user, Category c) { return new SendRequest(key, user, c, Map.of("name", "Asha", "otp", "4821", "order", "A1")); }
    }

    public static void main(String[] args) throws Exception {
        // 1. render + OTP delivered; missing variable fails fast
        Env e = new Env();
        NotificationResult r = e.svc.send(e.req("k1", "u1", Category.OTP));
        assert r.deliveries().size() == 1 && r.deliveries().get(0).body.equals("Hi Asha, your OTP is 4821");
        assert e.worker.runDue() == 1 && r.deliveries().get(0).status() == DStatus.SENT && e.sms.realSends.get() == 1;
        try { e.svc.send(new SendRequest("kx", "u1", Category.OTP, Map.of("name", "A"))); assert false; } catch (IllegalArgumentException ok) { }

        // 2. idempotency: same key twice => one notification, one send
        NotificationResult r2 = e.svc.send(e.req("k1", "u1", Category.OTP));
        assert r2 == r && e.worker.runDue() == 0 && e.sms.realSends.get() == 1;

        // 3. opt-out blocks marketing email only; mandatory OTP ignores opt-out
        e = new Env(); e.prefs.optOut("u2", Category.MARKETING, Channel.EMAIL); e.prefs.optOut("u2", Category.OTP, Channel.SMS);
        r = e.svc.send(e.req("m1", "u2", Category.MARKETING));
        assert r.deliveries().size() == 1 && r.deliveries().get(0).channel == Channel.PUSH && r.suppressed().contains("OPTED_OUT:EMAIL");
        assert e.svc.send(e.req("o1", "u2", Category.OTP)).deliveries().size() == 1;

        // 4. quiet hours: marketing at 23:00 waits until 08:00; OTP at 23:00 goes now
        e = new Env(); e.clock.t = 23 * H;
        r = e.svc.send(e.req("m1", "u1", Category.MARKETING));
        assert r.deliveries().get(0).nextAttemptAt == 32 * H;                       // 08:00 next day
        e.svc.send(e.req("o1", "u1", Category.OTP));
        assert e.worker.runDue() == 1;                                              // only the OTP
        e.clock.t = 32 * H; assert e.worker.runDue() == 2;                          // marketing email + push

        // 5. per-user marketing limit: 2 per day, third is suppressed
        e = new Env();
        assert !e.svc.send(e.req("a", "u1", Category.MARKETING)).deliveries().isEmpty();
        assert !e.svc.send(e.req("b", "u1", Category.MARKETING)).deliveries().isEmpty();
        r = e.svc.send(e.req("c", "u1", Category.MARKETING));
        assert r.deliveries().isEmpty() && r.suppressed().equals(List.of("RATE_LIMITED"));

        // 6. retry with backoff 1s, 2s then success
        e = new Env(); e.email.failNext(new TransientFailure("503"), new TransientFailure("503"));
        Delivery d = e.svc.send(e.req("o", "u1", Category.ORDER)).deliveries().get(0);   // EMAIL
        e.worker.runDue();   assert d.status() == DStatus.QUEUED && d.nextAttemptAt == 12 * H + 1000;
        assert e.worker.runDue() == 0;                                              // not due yet
        e.clock.t += 1000; e.worker.runDue(); assert d.nextAttemptAt == e.clock.t + 2000;
        e.clock.t += 2000; e.worker.runDue(); assert d.status() == DStatus.SENT && d.attempts == 3;

        // 7. permanent failure: no retry, not dead-lettered
        e = new Env();
        d = e.svc.send(e.req("o", "u3", Category.ORDER)).deliveries().get(0);       // u3's email starts with "bad"
        e.worker.runDue(); assert d.status() == DStatus.FAILED && d.attempts == 1 && e.worker.deadLetter.isEmpty();

        // 8. keeps failing => dead-letter after maxAttempts
        e = new Env(); e.email.down = true;
        d = e.svc.send(e.req("o", "u1", Category.ORDER)).deliveries().get(0);
        e.worker.runDue(); e.clock.t += 1000; e.worker.runDue(); e.clock.t += 2000; e.worker.runDue();
        assert d.status() == DStatus.DEAD && e.worker.deadLetter.contains(d);

        // 9. provider failover + circuit breaker
        e = new Env(); FakeProvider primary = new FakeProvider("ses"), backup = new FakeProvider("sendgrid"); primary.down = true;
        e.senders.put(Channel.EMAIL, new FailoverSender(List.of(primary, backup),
            List.of(new CircuitBreaker(2, 30_000, e.clock), new CircuitBreaker(2, 30_000, e.clock))));
        for (int i = 0; i < 3; i++) { Delivery x = e.svc.send(e.req("o" + i, "u1", Category.ORDER)).deliveries().get(0); e.worker.process(x); assert x.status() == DStatus.SENT; }
        assert primary.attempts.get() == 2 && backup.realSends.get() == 3;          // breaker opened after 2 failures: 3rd skipped primary
        e.clock.t += 30_000; Delivery x = e.svc.send(e.req("o9", "u1", Category.ORDER)).deliveries().get(0); e.worker.process(x);
        assert primary.attempts.get() == 3;                                         // half-open trial after cooldown

        // 10. priority: OTP is served before marketing even though marketing was queued first
        e = new Env(); List<Category> order = new ArrayList<>(); e.worker.onFinished(dd -> order.add(dd.category));
        e.svc.send(e.req("m", "u1", Category.MARKETING)); e.svc.send(e.req("o", "u1", Category.OTP));
        e.worker.runDue(); assert order.get(0) == Category.OTP;

        // 11. two workers grab the same delivery => sent once (claim is a compare-and-set)
        e = new Env(); Delivery shared = e.svc.send(e.req("o", "u1", Category.OTP)).deliveries().get(0);
        ExecutorService pool = Executors.newFixedThreadPool(8); List<Future<?>> fs = new ArrayList<>();
        final Env fe = e; for (int i = 0; i < 8; i++) fs.add(pool.submit(() -> fe.worker.process(shared)));
        for (Future<?> f : fs) f.get(); pool.shutdown();
        assert e.sms.attempts.get() == 1 && shared.status() == DStatus.SENT;

        System.out.println("ALL OK");
    }
}
```

**Why this is safe:**

- `claim()` is a **compare-and-set** (QUEUED to SENDING under a lock), so if two workers grab the same delivery only one sends. The test fires 8 threads at one delivery and the provider is called once.
- The delivery id is passed to the provider as an **idempotency key**, so a retry after a crash does not double-send.
- Transient and permanent failures are separate exception types, so the worker cannot accidentally retry a bad number forever.
- Retries are bounded (`maxAttempts`) and end in the dead-letter list, so nothing is silently dropped.
- `runDue` serves **CRITICAL before BULK**, and quiet-hours messages are **deferred** (`nextAttemptAt`), not dropped.
- The idempotency check is `computeIfAbsent` on the key, which is atomic per key (a unique index in the database).

**What the tests prove:** the template renders and a missing variable is rejected; a repeated key creates nothing new; opt-out suppresses only marketing email while a mandatory OTP still goes; marketing at 23:00 waits until 08:00 while an OTP goes immediately; a third marketing message in a day is suppressed; backoff is 1 s then 2 s then success on the third attempt; a bad address fails once with no retry; persistent failure dead-letters after 3 attempts; with the primary provider down, traffic goes to the backup and the breaker stops calling the primary after 2 failures, then retries it after the cooldown; OTP is processed before earlier-queued marketing; 8 concurrent workers send one delivery once.

**Known shortcuts:** the queue is in memory (production: Kafka topics per priority); the clock handles fixed timezone offsets, not daylight saving; no template versions or locales; the outbox, scheduler, provider callbacks (DELIVERED, BOUNCED), OTP expiry, the stuck-in-SENDING sweeper, campaigns and real provider adapters are described but not coded; the SQL and Redis behaviour above was not executed (the Java was).

**Easy extensions:** a new channel (one `Sender` plus a template row plus an entry in the channel map); a new provider (one adapter); a daily digest (batch deliveries per user); channel fallback (on FAILED push, create an SMS delivery); per-tenant budgets (a counter before `create`).

---

## 14. Interview cheat sheet

**HLD order:** requirements, numbers, entities, architecture, APIs, flow with outbox and priority isolation, no-loss and no-duplicate story, retries, provider failover, cost, caching and limits, indexes, sharding, failures, RBAC.
**LLD order:** requirements, entities, relations, patterns, core code, concurrency, extensions.

| Question | Short answer |
| --- | --- |
| How do you not lose a notification? | Save it and an outbox row in one transaction; at-least-once consumers; retries; DLQ |
| How do you not send twice? | Idempotency key at the API (unique index), delivery id as the provider's key, atomic claim by workers |
| Why separate topics per priority? | So a campaign cannot delay an OTP; each scales independently |
| Retry policy? | Exponential backoff with jitter for transient errors; no retry for permanent ones; cap, then DLQ |
| Provider is down? | Circuit breaker, backup provider, probe after cooldown |
| How do you respect provider limits? | Token bucket per provider; excess waits in the queue; scale on lag |
| Quiet hours and opt-outs? | Check preferences in the router; defer marketing past quiet hours; mandatory categories bypass |
| Kafka partition key? | `user_id`: per-user order and even spread |
| How do campaigns not melt the system? | Batched fan-out into the bulk topic at a capped rate |
| How do you stop SMS cost blowups? | Per-client budgets, OTP limits per phone, country allow-list, prefer push |
| Who may send a million-user campaign? | Marketer creates, Campaign Manager approves (maker-checker) |
| Delivery status? | Provider callbacks update the delivery; reconcile old SENT rows |

**Golden rules:** state assumptions, start simple and add depth when asked, explain the trade-off behind every choice, and practise the 2-minute story: "API with idempotency and outbox, priority Kafka topics, a router that applies preferences and limits, workers with retries, backoff and failover, DLQ for the rest". Similar problems: email service, push service, alerting system, OTP service, webhook delivery.
