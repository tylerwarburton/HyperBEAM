# `gas-ledger@1.0` — gas priced by a desk, charged from ETS

- **Device name:** `gas-ledger@1.0`
- **Depends-on:** `p4@1.0` (as its pricing device and ledger device),
  `message@1.0` (commitments), `process@1.0` (the desk's published state, read
  from the local process cache). Optionally the node's `on/schedule` hook.
- **License:** MIT.
- **Status:** Draft

## 1. Overview

`gas-ledger@1.0` is one device that `p4@1.0` uses as both its `pricing-device`
and its `ledger-device`, as `simple-pay@1.0` is. Prices, deposits, grants and
the sponsor pool belong to a **desk**: a process on the node that publishes
`prices`, `accounts` and `pool`. The device reads them every two seconds from
the local process cache, never per request, and keeps what the node has
charged itself:

    balance = deposited (desk) + matched + credited (top-up) - spent (node)

A charge never sends a message. Per-account counters live in ETS; a debit is
a single conditional `ets:select_replace/2` on one row, so concurrent charges
never overspend and never queue behind one process. Balances and what was
spent from them (spent, grant usage, pool spending, top-ups), matches and
welcome grants are written behind to the node's store under
`gas-ledger/<name>/r/` at least every second and are read back when the device
starts. A hard crash loses at most a second of charges, in the users' favour.
IP limits and hourly counts (`burn-24h`, `today`, `top`) are in memory only,
so nothing that grows with time reaches the store; a restart resets them.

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
               "needs-key": { "process": "<pid>", "key": "player-{address}",
                              "actions": ["Join"] } },
  "match": { "percent": 100, "cap": 1000000 },
  "surcharge": null,
  "free": [ { "process": "<token pid>", "action": "Transfer", "recipient": "<desk pid>" } ]
}
```

`processes` are multipliers in basis points (10,000 = 1x). A table that does
not parse is ignored and the previous one stays in force. `surcharge` is not
implemented and is ignored. Until the desk has published a table, everything
is priced 0.

`accounts`: `{ <addr>: { "d": { <token>: deposited }, "g": { <grantee>: [limit, expires, token, created] } } }`.
`expires` is epoch milliseconds (0 or null: never); `token` null means any
token in `pay-order`. `pool`: `{ <token>: deposited }`. Each key may be a JSON
string or a published map. Account and process IDs are compared lowercased.

## 3. Requests and classes

The **payer** is the committer of a request's commitments that are
private-key signatures (`rsa-pss-*`, `ecdsa-*`, `ed25519*`, `eddsa`,
`ethereum`, `typed_ethereum`, `solana`; algorithm from `type` or `alg`) and
that verify. An `hmac-*` commitment never names a payer.

| Class | Request |
|---|---|
| `write` | `POST` to a path with a `schedule` or `push` key (a `GET` push only waits for the node's own delivery, which `on/schedule` charges: a read) |
| `spawn` | a `write` whose scheduled message has `type: Process` |
| `read-signed` | anything else with a payer |
| `read` | anything else |

The scheduled message is the request's `body` if it is a message, else the
request itself (an ANS-104 item). Its **target** is its own signed `target`,
else the process at the head of the path, which is where the scheduler puts a
message with no `target`. Price = `ceil(classes[class] * multiplier / 10000)`.

Price 0, counted with kind `exempt` or `free`:
- signers in node option `gas_exempt_signers`;
- a `write` matching a `free` rule: target, `Action`, and `Recipient` if given.

## 4. Keys

| Key | Caller | Result |
|---|---|---|
| `estimate` | p4, before | the price |
| `price` | p4, after | the price if the result's `status` is 2xx, else 0 |
| `balance` | p4 (with `target`) | `true` if a grant or the welcome grant covers the price, else the payer's own balance in PUSD units (p4 refuses with 402 when it is below the price). `true` always in `shadow`. |
| `balance` | `~p4@1.0/balance` (no `target`) | the signer's own balance |
| `charge` | p4, as the kernel (`priv/hook-caller`) or signed by the node | debits the payer; 402 if nothing covers it. Refused (403) otherwise. |
| `topup` | operator, signed `type: gas-topup` | credits `account` (or `pool`) by `amount` in `token`, in both ledgers |
| `schedule` | the `on/schedule` hook | see §6 |
| `account`, `pool`, `top`, `prices` | anyone, `GET` | JSON, §7 |

A replayed write is free: the scheduler answers a known message ID with 409,
and `price` prices any non-2xx result at 0. No `timestamp` tag is needed.

## 5. Who pays

The first that covers the whole price:

1. the payer's own balance, tokens in `pay-order`;
2. grants to the payer, oldest `created` first, within the grant's `limit`
   (tracked by the node per grant) and the granter's own balance;
3. the welcome grant (class `write` only): a wallet with no deposits and no
   spending gets `welcome.writes` writes, once, each paid by the pool, if
   - `needs-key` is unset, or that process publishes the key for the wallet,
     or the request is a write to that process whose signed `Action` is in
     `needs-key.actions`;
   - the client IP (`priv/ip`, set from `http_trusted_proxies`) has room in
     `per-ip-day`, its IPv6 /48 in `per-v6-48-day`, and the node in
     `per-node-hour`; a request with no IP gets no welcome;
   - the pool has funds;
4. otherwise 402 (p4's shape: `status`, `price`, `balance`).

**First-deposit match.** The first time the device sees a wallet with a
deposit, it credits `min(deposit * percent / 100, cap)` from the pool, if the
pool has it, and records that it did, durably, whether or not it paid.

## 6. `on/schedule`

Input `{ body, process, source, from-process?, priv/hook-caller = kernel }`.
`source = http` passes (p4 charged it). `delivery` is charged to the owner
(definition signer) of `from-process`; `local` to the body's signer. The
node's own messages, exempt signers and processes in `gas_exempt_processes`
pass free. Price: `write` at the target's multiplier. Own balance, then grants;
no welcome grant. Each message is charged once: the hook runs before the
scheduler's duplicate check, and a refused delivery is retried. A message
charged in the last 25 hours is remembered in memory, and a message that the
scheduler has already assigned on the target (its
`~scheduler@1.0/message-slots/<pid>/<signature id>` index, which survives a
restart) is not charged. A double charge needs a message charged, never
assigned, and offered again after a restart. Refusal: `{error, #{status => 402, ...}}`. A crash is
counted in `gas_hook_errors_total` and allows.

## 7. Read endpoints

- `GET /~gas-ledger@1.0/account?account=<addr>` →
  `{ account, balances: { <token>: { deposited, matched, credited, spent, balance } }, welcome: { granted, left }, grants-received: [ { granter, limit, spent, expires, token, created } ], today: { writes, spent }, mode, prices-version }`
- `GET /~gas-ledger@1.0/pool` →
  `{ node, pool: { <token>: { deposited, spent, balance } }, welcome-issued: { today, total }, matched-total, burn-24h, mode }`
- `GET /~gas-ledger@1.0/top?n=50` → `[ { account, spent-24h, writes-24h, kind } ]` (n at most 500)
- `GET /~gas-ledger@1.0/prices` → `{ prices, desk, refreshed-at }`

Usage for `today` and `top` is kept in memory, per hour, for 25 hours.

## 8. Modes and node options

`gas_mode`: `off` (prices 0), `shadow` (the default: everything priced and
metered against a separate shadow ledger; `balance` always passes; real
balances untouched), `enforce`. The shadow and real ledgers are separate
rows, so switching to `enforce` starts from the real ledger.

| Option | Meaning |
|---|---|
| `gas_mode` | `off` / `shadow` / `enforce` |
| `gas_desk` | the desk's process ID on this node |
| `gas_exempt_signers` | signers whose requests are free |
| `gas_exempt_processes` | processes whose deliveries are free |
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
`ip_limit`, `node_limit`, `no_ip`, `unsigned`.

## 10. Example node configuration (`config.json`)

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
  "gas_exempt_signers": ["<operator address>"],
  "gas_exempt_processes": ["<every process we run on this node, incl. the PUSD lane>"],
  "http_trusted_proxies": ["127.0.0.1"]
}
```

`http_trusted_proxies` must name the reverse proxy, or every request carries
the proxy's IP and the welcome limits count the proxy. The `schedule` hook
needs a node with the `on/schedule` hook point.
