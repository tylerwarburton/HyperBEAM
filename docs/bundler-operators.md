# Using a shared bundler

Any HyperBEAM node can archive its schedule through another node's
`~bundler@1.0` instead of Turbo. You pay in AR, from a balance you top up.
Paralith runs one at `https://hyperbeam.paralithmarkets.com`.

| | Paralith bundler | Turbo |
|---|---|---|
| Payment | AR | AR, card, ETH, SOL, ... |
| Fee | 30% of each deposit | 35% of each deposit |
| Bytes | Network price: each item pays its share of a 256 KiB chunk | Turbo's per-byte price |
| Per-item fee | none | yes |

## 1. Point your node at it

In your node config, list the bundler first and Turbo after it:

```json
"scheduler-upload-url": [
  "https://hyperbeam.paralithmarkets.com/~bundler@1.0/item",
  "https://upload.ardrive.io/v1/tx"
]
```

Each archive window goes to the first target that takes it. A bundler that
refuses, is unreachable or answers 402 (no balance) hands the window to the
next target straight away, so an empty balance never stalls archiving. Set
`scheduler-upload-retry-seconds` to at least the bundler's dispatch window
plus mining time (Paralith bundles hourly: 7200 is safe).

## 2. Read the terms and your balance

Your balance belongs to the address that signs your archive items: your
scheduler's key, normally the node's wallet.

```bash
curl -s -H 'accept: application/json' \
  "https://hyperbeam.paralithmarkets.com/~bundler@1.0/balance?address=<your address>"
```

The reply gives:
- `balance`: winston;
- `wallet`: where deposits go;
- `credit-tag`: the tag that names who is credited;
- `fee-percent`;
- `confirmations`: how deep a deposit must be mined;
- `chunk-price`: winston per 256 KiB.

Without `address` you get the terms alone.

## 3. Top up

A deposit is an Arweave transfer to `wallet`. It credits the amount less the
fee, once it is mined `confirmations` deep. The bundler checks every 5
minutes.

The deposit credits the address named in its `Bundler-Credit` tag. With no
such tag, it credits the wallet that sent it, so a plain transfer is never
lost. Turbo's `Turbo-Credit-Destination-Address` tag works too.

To be credited without waiting for the next check, post the transfer's ID
once it is mined:

```bash
curl -s -X POST -H 'content-type: application/json' -d '{"tx_id":"<transfer id>"}' \
  https://hyperbeam.paralithmarkets.com/~bundler@1.0/turbo-account
```

The reply is 202 while the transfer is not yet deep enough and 200 once it
is credited. Posting it again credits nothing more.

### From your node, with its own wallet

`POST /~bundler@1.0/topup` on **your** node sends the transfer from the node's
wallet, so the key never leaves the box. It spends your AR, so the node takes
it only when the request is signed by the node's `operator` (by default the
node's own key) and the signature covers:

| Key | Value |
|---|---|
| `type` | `bundler-topup` |
| `amount` | winston, a whole number |
| `from` | your node's wallet address. A copy sent to another of your nodes moves nothing. |
| `created` | a time later than your last top-up's, e.g. Unix milliseconds. A copy sent again moves nothing. |
| `bundler` (optional) | the bundler's URL. Defaults to the first `~bundler@1.0` entry in `scheduler-upload-url`. |
| `wallet` (optional) | the bundler wallet you expect. If the bundler names another, the top-up is refused. |
| `for` (optional) | the address to credit. Defaults to the node's address. |

Unsigned keys are ignored. From the node's remote console:

```erlang
Operator = ar_wallet:load_keyfile("/path/to/operator-key.json"),
Node = hb_util:human_id(ar_wallet:to_address(hb:wallet())),
hb_http:post(<<"http://127.0.0.1:8734">>,
    hb_message:commit(#{
        <<"path">> => <<"/~bundler@1.0/topup">>,
        <<"type">> => <<"bundler-topup">>,
        <<"amount">> => <<"500000000000">>,   % 0.5 AR
        <<"from">> => Node,
        <<"created">> => integer_to_binary(os:system_time(millisecond))
    }, #{ <<"priv-wallet">> => Operator }),
    #{}).
```

Any client that signs HTTP messages with your operator key can send the same
request. The reply gives the `transfer` ID, the `wallet`, the `amount`, the
network `reward`, and the winston it will `credits` once mined.

## 4. Check

- `GET /~bundler@1.0/balance?address=<you>`: your balance falls as windows
  are taken.
- `GET /~bundler@1.0/spend`: every signer's balance and bytes today, and the
  bundler's fee and total owed.
- Your node's uploader status counts bytes and fallbacks per target.

## Turbo SDK clients

Turbo's SDK always calls `<url>/v1/...`. A bundler node serves it through
four keys, mapped by its proxy:

```nginx
# Turbo-compatible paths on a bundler node (in its server block; `hb' is
# the node's upstream).
location ~ ^/(v1/)?tx(/[^/]+)?$ {
    limit_except POST { deny all; }
    proxy_set_header Content-Type application/ans104;
    rewrite ^ /~bundler@1.0/turbo-tx break;
    proxy_pass http://hb;
}
location = /v1/account/balance/arweave {
    rewrite ^ /~bundler@1.0/turbo-account break;   # keeps ?address=
    proxy_pass http://hb;
}
location ~ ^/v1/price/(bytes|arweave)/\d+$ {
    rewrite ^/v1/price/bytes/(\d+)$ /~bundler@1.0/turbo-price?bytes=$1 break;
    rewrite ^/v1/price/arweave/(\d+)$ /~bundler@1.0/turbo-price?winston=$1 break;
    proxy_pass http://hb;
}
location = /v1/info {
    rewrite ^ /~bundler@1.0/turbo-info break;
    proxy_pass http://hb;
}
```

```ts
TurboFactory.authenticated({
  privateKey: jwk,
  uploadServiceConfig:  { url: 'https://<bundler host>' },
  paymentServiceConfig: { url: 'https://<bundler host>' },
  gatewayUrl: 'https://arweave.net',
});
```

What works: uploads up to 10 MiB, `getBalance`, `getUploadCosts`, and
`topUpWithTokens` with `token: 'arweave'`. What differs from Turbo:
- **Units.** A winc here is one winston of balance. Turbo's credits are its
  own unit.
- **Large uploads.** Chunked uploads are not served: pass
  `chunkingMode: 'disabled'` for items over 10 MiB.
- **Receipts are not signed.** The SDK does not check them.
- **Prices.** `getUploadCosts` prices the data bytes. An upload is charged
  for the whole item, headers included.

`permaweb-deploy --uploader-type hyperbeam` posts to `/~bundler@1.0/item`
directly and needs no mapping.

## Running a bundler

The settings that make a node a bundler for others:

| Option | Default | |
|---|---|---|
| `bundler-key-location` | the node's key | keyfile of the wallet that signs and pays for bundles, and receives deposits |
| `bundler-fee-percent` | 0 | share of each deposit the operator keeps, 0-99 |
| `bundler-credit-confirmations` | 3 | depth before a deposit credits |
| `bundler-credit-poll-ms` | 300000 | how often deposits are read |
| `bundler-credit-gateway` | `https://arweave.net` | where deposits are read |
| `bundler-max-bundle-dispatch-delay` | 30000 | the longest an item waits for its bundle |
| `bundler-max-size`, `bundler-max-items` | 100 MB, 1000 | when a bundle goes early |
| `bundler-accept` | `funded` | `anyone` takes every item at the node's cost, with no balances |
