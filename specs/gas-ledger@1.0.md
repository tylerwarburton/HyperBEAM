# `gas-ledger@1.0` — gas priced by a desk, charged from ETS

- **Device name:** `gas-ledger@1.0`
- **Depends-on:** `p4@1.0` (as its pricing device and ledger device, for
  reads), the node's `on/schedule` hook (`scheduler@1.0`, for every write),
  `message@1.0` (commitments), `process@1.0` (published state, read from the
  local process cache).
- **License:** MIT.
- **Status:** Draft

## 1. Overview

`gas-ledger@1.0` is one device in two places. It is `p4@1.0`'s `pricing-device`
and `ledger-device`, as `simple-pay@1.0` is, and p4 uses it to price and
charge **reads**. It is also the handler of the node's `on/schedule` hook, and
there it charges **every write**: each assignment the node's scheduler makes,
at the moment it is made, against the exact message and process assigned.

Prices, deposits, grants and the sponsor pool belong to a **desk**: a process
on the node that publishes `prices`, its accounts and `pool`. The device reads
them every two seconds from the local process cache, never per request, and
keeps what the node has charged itself:

    balance = deposited (desk) + matched + credited (top-up) - spent (node)

A charge never sends a message. Per-account counters live in ETS; a debit is
a single conditional `ets:select_replace/2` on one row, so concurrent charges
never overspend and never queue behind one process. Balances and what was
spent from them (spent, grant usage, pool spending, top-ups), matches and
welcome grants are written behind to the node's store under
`gas-ledger/<name>/r/` at least every second and are read back when the device
starts. A row stays marked for writing until the store has accepted it: a
failed write is retried at the next flush. A hard crash loses at most a second
of charges, in the users' favour. IP limits, hourly counts (`burn-24h`,
`today`, `top`) and free-transfer counts are in memory only, so nothing that
grows with time reaches the store; a restart resets them.

**Memory is bounded.** Everything else the device remembers (process owners,
`needs-key` answers, charged assignments, the `/top` answer) has an expiry and
is dropped once expired; usage rows are kept 25 hours. No endpoint walks a
table per request (§7).

## 2. Units and the price table

Amounts are integers in a token's base units. Classes are priced in PUSD
units; a token's `rate` `[num, den]` converts: `units = ceil(pusd * num / den)`.
The desk publishes `prices` (JSON):

```json
{
  "version": 1,
  "tokens": { "<token pid>": { "symbol": "PUSD", "decimals": 6, "rate": [1, 1] } },
  "pay-order": ["<token pid>"],
  "classes": { "write": 50, "read-signed": 1, "read": 0, "spawn": 1000000 },
  "processes": { "<pid>": 15000 },
  "welcome": { "writes": 100, "per-ip-day": 3, "per-v6-48-day": 10,
               "per-node-hour": 300,
               "needs-key": { "processes": ["<pid>"], "key": "player-{address}",
                              "actions": ["Join"] } },
  "match": { "percent": 100, "cap": 1000000 },
  "surcharge": null,
  "free": [ { "process": "<token pid>", "action": "Transfer", "recipient": "<desk pid>",
              "min-quantity": 1000, "balance-key": "balance-{address}" } ],
  "free-reads": [ { "process": "<pid>", "path": "/{process}~process@1.0/now/catalog" } ]
}
```

`free-reads` lists the reads that cost nothing, signed or not: the few feeds
every viewer of a site shares, which cost the node the same however many
people watch them. A read not on the list keeps its class price. `path` is
compared with the request's path without its query, segment by segment;
`{process}` is replaced by `process`, and a segment ending in `*` matches
any segment that starts with what comes before it (`book-*`). Only a `GET` is matched: a dry-run (a `POST` that runs without
scheduling) is never free.

`processes` are multipliers in basis points (10,000 = 1x). A table that does
not parse is ignored and the previous one stays in force. `surcharge` is not
implemented and is ignored. Until the desk has published a table, everything
is priced 0 (fail-open, §9).

Accounts: when `deskinfo` (a JSON object) names `buckets`, the desk publishes
them in `accounts-0` .. `accounts-<buckets - 1>`, and the device reads all of
them as one map. A bucket that is absent or does not decode refuses the whole
read: the last index stands, as a bucket's accounts must never read as no
deposits. A desk without `buckets` publishes one `accounts` key. Either way a
row is `{ <addr>: { "d": { <token>: deposited }, "g": { <grantee>: [limit, expires, token, created] } } }`.
`expires` is epoch milliseconds (0 or null: never); `token` null means any
token in `pay-order`. `pool`: `{ <token>: deposited }`. Each key may be a JSON
string or a published map. Account and process IDs are compared lowercased.

## 3. What is charged, and to whom

**Payers.** A payer is named only by a commitment that is a private-key
signature (`rsa-pss-*`, `ecdsa-*`, `ed25519*`, `eddsa`, `ethereum`,
`typed_ethereum`, `solana`; algorithm from `type` or `alg`) and that verifies.
An `hmac-*` commitment never names a payer. Nobody is exempt, in any mode:
the node's own key pays like any signer, and `gas_exempt_signers`,
`gas_exempt_processes` and `gas_exempt_spawners` are read and ignored (a
warning says so once).

**Writes are charged at assignment, by `on/schedule` (§6), never by p4.** One
invariant covers every path: each assignment this node makes is charged once,
before it is made, for the message and process the scheduler actually
assigns, whatever the request around it says (its `subject`, its `target`,
its path spelling). The class is `spawn` for a `type: Process` message, else
`write`; the price is `ceil(classes[class] * multiplier(process) / 10000)`.

| Source of the assignment | Payer |
|---|---|
| `http` | the single private-key signer of the assigned message **whose signature names the process**; else the single private-key signer of the HTTP request (`priv/request`) whose signature names it |
| `local` | the single private-key signer of the assigned message whose signature names the process |
| `delivery` (an outbox message of a process on this node) | the owner of the sending process: the single private-key signer of its definition |

An assignment is charged only to someone who authorised putting it on that
process. A signature names the process when the keys it commits include a
`target` that is the process, a `path` that begins with it, or
`type: Process` (a spawn, whose process ID is the message's own). Keys that
only another commitment covers (an HMAC anyone can add) name nothing. So a
signed message with no `target`, which anyone can put on any process, is
never charged to its signer on a process it did not name: the request that
chose the process pays, or nobody can and it is refused. ANS-104 items sign
`target`; httpsig clients sign `target` too.

Nothing is free because nobody can be named: in `enforce`, an assignment
with no single payer (as above) is refused, which also refuses a spawn whose
definition does not have exactly one private-key signer.

**Reads are charged by p4.** p4 prices a request through `estimate`/`price`:

| Class | Request |
|---|---|
| `write`, `spawn` | a `POST` to a path with a `schedule` or `push` key: priced **0** by p4 (charged at assignment) |
| `read-signed` | anything else with a payer |
| `read` | anything else |
| (0) | a `GET` on the `free-reads` list (§2) |

A path spelling that p4 does not see as a write is at worst priced as a read
by p4, and is still charged as a write when it is assigned.

**Free writes.** A `write` whose target, `Action` and (if the rule names one)
`Recipient` match a `free` rule is free only if it moves money: its
`Quantity` is at least `min-quantity` and at least what the write would have
cost (in the token's units), and the sender's balance, as the token publishes
it under `balance-key` (default `balance-{address}`, from the local process
cache, never a scheduled read; anything but an integer is 0), covers it after
the free transfers this node let through for that sender in the last two
minutes. A free transfer is one the desk will credit: its `Quantity` is also
at least the table's `min-share` (PUSD units, or a map of token to units),
below which the desk refunds instead of crediting. The sender is the payer, or the sending process for a delivery.
Otherwise it is priced as a write.

**Tags** are matched with `-` and `_` removed and case ignored. If two keys of
a message match one name (`a-ction` and `action`), that tag is ambiguous and
no rule (`free`, `needs-key.actions`) applies to it.

## 4. Keys

| Key | Caller | Result |
|---|---|---|
| `estimate` | p4, before | the price of a read; 0 for a write, and always 0 in `shadow` |
| `price` | p4, after | the price if the result's `status` is 2xx, else 0 |
| `balance` | p4 (with `target`) | `true` if a grant or the welcome grant covers the price, else the payer's own balance in PUSD units (p4 refuses with 402 when it is below the price). `true` always in `shadow`. |
| `balance` | `~p4@1.0/balance` (no `target`) | the signer's own balance |
| `charge` | p4, as the kernel (`priv/hook-caller`) or signed by the node | debits the payer; 402 if nothing covers it. Refused (403) otherwise. |
| `topup` | operator, signed `type: gas-topup` | credits `account` (or `pool`) by `amount` in `token`, in both ledgers |
| `schedule` | the `on/schedule` hook | §6 |
| `account`, `pool`, `top`, `prices` | anyone, `GET` | JSON, §7 |

p4 hands the payers it verified to the ledger in the request's
`priv/p4-payers`; without it the ledger verifies them itself.

## 5. Who pays

The first that covers the whole price:

1. the payer's own balance, tokens in `pay-order`;
2. grants to the payer, oldest `created` first, within the grant's `limit`
   (tracked by the node per grant) and the granter's own balance;
3. the welcome grant (class `write` from `http` only): a wallet with no
   deposits and no spending gets `welcome.writes` writes, once, each paid by
   the pool, if
   - `needs-key` is unset, or any of its `processes` (1-16: a sharded
     game's shards) publishes the key for the wallet, or the write is to one
     of them and its signed `Action` is in `needs-key.actions`;
   - the client IP (given to the hook as `priv/ip`, set from
     `http_trusted_proxies`) has room in `per-ip-day`, its IPv6 /48 in
     `per-v6-48-day`, and the node in `per-node-hour`; no IP, no welcome;
   - the pool has funds;
4. otherwise 402 (p4's shape: `status`, `body`, `price`, `balance`).

**First-deposit match.** The first time the device sees a wallet with a
deposit, it credits `min(deposit * percent / 100, cap)` from the pool, if the
pool has it, and records that it did, durably, whether or not it paid.

## 6. `on/schedule`

Input `{ body, process, source, from-process?, remote?, priv/ip?,
priv/request?, priv/hook-caller = kernel }` (`scheduler@1.0` §3a). The scheduler runs the
hook for every assignment, for every source, spawns included, after it has
verified the message and before it assigns it; and the node runs it for an
outbox delivery that leaves for another node's scheduler, with
`remote: true`, before it is sent (proxied by the scheduler, or posted to a
location a 307 named). **The node whose process sent a message charges for
it, wherever it goes**; a peer node's deliveries arrive over HTTP signed by
that node, so list peer node wallets in `gas_exempt_signers`.

Price, payer and exemptions are §3; who pays is §5. Each assignment is
charged once. A message is offered again after a refusal or a retry, and the
scheduler refuses one it has assigned (409), so a charged assignment is
remembered: in memory for 10 minutes (25 hours for a delivery that left),
and after that by the scheduler's own index of what it assigned
(`~scheduler@1.0/message-slots/<pid>/<signature id>`, which survives a
restart). An assignment is the target process with the message's signed ID,
or, for a delivery, with its origin (`from-process`, `from-slot`,
`from-outbox-key`), so a copy re-signed for a redirect is the same delivery.
A double charge needs a message charged, never assigned, and offered again
after a restart (or, for a remote delivery, more than 25 hours later).

Refusal: `{error, #{ status => 402, body, price, balance }}`, which reaches an
HTTP client as p4's 402. The node makes every refusal of a delivery a 402,
which its deliverer retries. A crash in the handler is counted in
`gas_hook_errors_total` and allows.

## 7. Read endpoints

- `GET /~gas-ledger@1.0/account?account=<addr>` →
  `{ account, balances: { <token>: { deposited, matched, credited, spent, balance } }, welcome: { granted, left }, grants-received: [ { granter, limit, spent, expires, token, created } ], today: { writes, spent }, mode, prices-version }`
- `GET /~gas-ledger@1.0/pool` →
  `{ node, pool: { <token>: { deposited, spent, balance } }, welcome-issued: { today, total }, matched-total, burn-24h, mode }`
- `GET /~gas-ledger@1.0/top?n=50` → `[ { account, spent-24h, writes-24h, kind } ]` (n at most 500)
- `GET /~gas-ledger@1.0/prices` → `{ prices, desk, refreshed-at }`
- `GET /~gas-ledger@1.0/estimate?process=<pid>&action=<A>` → `{ process, action, price, estimate, nodes, unpayable, mode }`: what a write holds by default for its chain (section 10). Without `process` the key is p4's `estimate`.
- `GET /~gas-ledger@1.0/chains?n=100[&payer=|&process=]` → `{ mode, in-flight, recent: [ { chain, process, action, payer, estimate, held, drawn, backed, forwarded, ended, released, at } ], by-action: [ { process, action, chains, mean-drawn, max-drawn, estimate, over-estimate, over-estimate-units, overruns, overrun-units, ended } ] }`
- `account` also answers `chain: { mode, held, backed, ended }`.

Usage for `today` and `top` is kept in memory, per hour, for 25 hours.
`account` reads only that account's rows. `top` walks the usage table at most
once every 10 seconds, one caller at a time; the others get the last answer.

## 8. Modes and node options

`gas_mode`: `off` (prices 0; p4 and the scheduler behave as without the
device), `shadow` (the default: everything priced and metered against a
separate shadow ledger, and **no response or status is ever changed**:
`estimate` is 0, `balance` passes, `charge` and the hook allow and only
count, and a crash in any key allows), `enforce`. The shadow and real ledgers
are separate rows, so switching to `enforce` starts from the real ledger.

| Option | Meaning |
|---|---|
| `gas_mode` | `off` / `shadow` / `enforce` |
| `gas_desk` | the desk's process ID on this node |
| `gas_exempt_signers`, `gas_exempt_processes`, `gas_exempt_spawners` | read and ignored: nobody is exempt |
| `gas_chain_default_writes` | writes estimated for a chain of a process never measured (default 20; it holds twice that) |
| `gas_chain_mode` | `off` (default) / `shadow` / `enforce`: who pays for a delivery (section 10) |
| `gas_node_name` | the instance name: state and store prefix. One instance per name per VM. |
| `gas_store` | the store for the write-behind (default: the node's `store`) |

## 9. Metrics

No per-address labels. `gas_charges_total{class,kind}`,
`gas_charged_units_total{token,kind}` (`kind`: `own|grant|welcome|match|exempt|free`),
`gas_refused_total{reason}`, `gas_shadow_would_charge_units_total`,
`gas_shadow_would_refuse_total{reason}`, `gas_pool_balance_units{token}`,
`gas_welcome_issued_total`, `gas_desk_refresh_age_seconds`,
`gas_charge_seconds` (histogram), `gas_hook_errors_total`.
Refusal reasons: `no_funds`, `welcome_used`, `needs_key`, `pool_empty`,
`ip_limit`, `node_limit`, `no_ip`, `unsigned` (no single payer can be named).

In `enforce` the device fails closed: until the desk has been read (no price
table), or if the hook crashes, an assignment is refused with 503 and
`retry-after` (the deliverer retries). In `shadow` it allows and counts. A
ledger whose stored rows cannot be listed does not start; a row that cannot
be read back is set aside with a warning. `gas_desk_refresh_age_seconds`
counts from the instance's start until the first read, and the node logs a
`warning` once.

## 10. Chains (`gas_chain_mode`)

The design is paralith-mono `docs/plans/GAS_CHAIN_BILLING.md`. With chains on,
whoever starts a chain pays for all of it, and no message of it is dropped
silently:

- **The hold.** A signed write holds twice its estimate (below), or its
  `Gas-Limit` tag if that is more (a `Gas-Limit` never lowers it), from what
  its signer can spend (own balance, grants, welcome writes, less what its
  chains in flight hold), or is refused with 402 and `held`, `limit`,
  `estimate`, `unpayable`.
- **The estimate** of a `(process, Action)` is the 90th percentile of what its
  chains cost, one sample per payer per day (the most that payer's chains cost
  that day), at most 32 payers, each sample kept 7 days: one payer's costly
  loop moves no one else's hold. An `Action` never measured is estimated at the
  process's largest estimate, and a process never measured at
  `gas_chain_default_writes` writes. An estimate below one write is forgotten
  with its rollup (hourly). `/estimate` gives `estimate` and `hold`.
- **Hops.** Every message the chain causes on this node is paid from the hold.
  Past it, the chain's payer pays from what it has that none of its chains
  holds (never below zero); then the grants made to the *sending process* pay
  (the process ID is the grantee). With none left the message is not assigned:
  a 402 with `gas: exhausted`, which the deliverer finishes as terminal, and a
  `warning` (`gas_chain_ended`) names the process, sender, payer and units.
- **Free top-ups.** A top-up the table makes `free` starts a chain that is free
  within a hold like any other (twice its estimate), then is paid by the
  senders' backers, then ends. `gas_chain_free_roots_total` counts them.
- **Other nodes.** A delivery that leaves takes a forward out of the hold: the
  peer's `/estimate` for its target (asked in the background, kept 10 minutes),
  else one write; nothing for a node with no desk. The peer bills this node's
  wallet, as any signer. A push this node receives (a message naming its
  `from-process`) holds one estimate, ignores any `Gas-Limit` on it, and is
  refused with a terminal `gas: exhausted` when its signer cannot pay. A peer
  whose desk takes none of this node's tokens is `unpayable`: a hop to it ends
  (`gas: unpayable`), and a write whose estimate records it is refused at the
  start. A peer that answers a page that is not JSON is asked again later.
- **Durable.** A chain, its hold, what it drew, what is in flight, and which
  chain each message and computed slot is of (each naming the chain's payer)
  are durable rows with binary keys: a restart loses track of nothing. A
  message's row goes when its slot is computed, a slot's when its outbox's last
  entry is assigned or finished, a chain's when it is released. A message of a
  chain released while it waited still bills its payer.
- **Release.** A chain is released when nothing of it is in flight, or after
  10 idle minutes; what is left of the hold goes back, and its cost is a sample
  of its estimate.
- **Modes.** `shadow` runs the chain model on its own ledger (`chain`) beside
  the model in force and refuses nothing; `enforce` replaces the per-delivery
  charge. Every durable row is keyed by binaries, so a node rolled back to an
  older build still reads its store.

**Welcome is a float.** When a wallet's first deposit is credited, its unused
welcome writes are retired and what its spent ones cost the sponsor pool is
repaid to the pool from that deposit (`wsettled`, once per wallet). Wallets
that had deposited before a ledger first ran this keep what they have.

Metrics: `gas_chain_units_total{kind}` (`drawn|overrun|backed|forwarded`),
`gas_chain_refused_total{reason,mode}`, `gas_chain_ended_total{reason,mode}`,
`gas_chain_released_total{reason}`, `gas_chain_orphans_total`,
`gas_chain_free_roots_total`.

## 11. Example node configuration (`config.json`)

```json
{
  "on": {
    "request":  { "device": "p4@1.0", "pricing-device": "gas-ledger@1.0", "ledger-device": "gas-ledger@1.0" },
    "response": { "device": "p4@1.0", "pricing-device": "gas-ledger@1.0", "ledger-device": "gas-ledger@1.0" },
    "schedule": { "device": "gas-ledger@1.0" }
  },
  "p4_non_chargable_routes": [
    { "template": "^/~p4@1\.0/balance$" },
    { "template": "^/~meta@1\.0" },
    { "template": "^/~gas-ledger@1\.0/(account|pool|top|prices)$" }
  ],
  "gas_mode": "shadow",
  "gas_node_name": "paralith",
  "gas_desk": "<gas desk pid on this node>",
  "gas_exempt_signers": ["<operator address>", "<this node's address>", "<each peer node's address>"],
  "gas_exempt_processes": ["<every process we run on this node, incl. the PUSD lane>"],
  "gas_exempt_spawners": ["<the Yap launchpad>", "<the Rugless launchpad>"],
  "http_trusted_proxies": ["127.0.0.1"]
}
```

`http_trusted_proxies` must name the reverse proxy, or every request carries
the proxy's IP and the welcome limits count the proxy. Without the `schedule`
hook no write is charged.
