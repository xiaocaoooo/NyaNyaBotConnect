# NyaNyaBotConnect

Client-side protocol bridge for [NyaNyaBot](https://github.com/xiaocaoooo/NyaNyaBot).

`nyanyabot-connect` runs next to your IM protocol implementation (NapCat, LLOneBot/LLBot, Lagrange,
LLBot/Satori-compatible endpoints, ...). On one side it speaks **OneBot v11**, **Milky** or
**Satori** to that implementation; on the other side it dials the NyaNyaBot host over a single
WebSocket carrying a custom **Noise-encrypted** message protocol.

Everything protocol-specific is normalized and encrypted inside this process, so the host only ever
sees OneBot v11 shaped events and OneBot v11 shaped action calls.

* Crate: `nyanyabot-connect` (binary `nyanyabot-connect` + reusable library), version `0.1.0`
* Edition 2024, `license = "MIT"`, `publish = false` (not published to crates.io) — see `Cargo.toml`
* Chinese documentation: [README_zh.md](README_zh.md) (same structure, section by section)

---

## 1. What this is

### 1.1 Role

The repository implements exactly one direction of a two-process link:

```text
IM protocol side (NapCat / Milky / Satori / ...)
        ^   OneBot v11 (forward WS, reverse WS, HTTP API, HTTP Webhook)
        |   Milky (WS events + HTTP /api/{action})
        |   Satori (WS /v1/events + HTTP /v1/{action})
        v
  NyaNyaBotConnect   <-- this repository
        |  normalize to OneBot v11 shape, encrypt with Noise_KKpsk0, fragment, heartbeat-reply
        v
     NyaNyaBot       <-- custom protocol over one WebSocket (host side is NOT in this repo)
```

Terminology used consistently throughout this repository and this document
(`src/config.rs`, `src/downstream/mod.rs`):

| Term | Means | Socket direction |
|------|-------|------------------|
| **upstream** | the NyaNyaBot host | Connect dials out (`upstream.url`), Connect is the Noise **initiator** |
| **downstream** | the IM protocol implementation | depends on the transport: Connect dials out (OneBot forward WS, Milky, Satori) or listens (OneBot reverse WS, HTTP Webhook) |

Connect is the initiator towards the host because it usually sits behind NAT
(`src/session.rs`, "Connect 通常在 NAT 后，只能出连，所以它做 initiator").

### 1.2 What it is not

* It is **not** an IM client and holds no QQ account session. All account state stays in the
  protocol implementation below it.
* It is **not** the NyaNyaBot host, and it does not implement the host side of the encrypted
  protocol. Both Noise roles are shipped (`crypto::Handshake::initiator` and
  `crypto::Handshake::responder`, `src/crypto.rs`), but the binary only ever uses `initiator`;
  `responder` is exported so a peer — or a test mock — can be built against identical primitives.
  The integration test in `tests/dual_process_e2e.rs` uses it as the stand-in host.
* It is **not** a gRPC/protobuf component. There is **no dependency on
  [nyanyabot-proto](https://github.com/xiaocaoooo/nyanyabot-proto)** in `Cargo.toml` or
  `Cargo.lock`: `nyanyabot-proto` defines the NyaNyaBot *plugin* API (`nyanyabot.plugin.v1`), which
  is unrelated to the Connect link. The Connect wire protocol is hand-rolled JSON over Noise and
  lives in `src/protocol.rs`.
* It is **not** a general OneBot server for arbitrary clients. The only listeners it opens are the
  OneBot reverse-WebSocket endpoint, the OneBot HTTP Webhook endpoint, and the read-only status
  panel.

### 1.3 Library surface

`src/lib.rs` declares these public modules:

```text
pub mod bridge;            pub mod protocol;           pub mod shared;
pub mod config;            pub mod satori_translate;   pub mod webui;
pub mod crypto;            pub mod session;            pub mod wsstream;
pub mod downstream;        pub mod fragment;
pub mod private_api;       // re-export facade over downstream::private_api
```

and re-exports pieces intended to be shared with the host so both sides cannot drift:

| Export | Source | Purpose |
|--------|--------|---------|
| `Handshake`, `Transport` | `src/crypto.rs` | Noise KKpsk0 handshake and sealed transport |
| `Message`, `ControlOp`, `BotDescriptor`, `PROTOCOL_VERSION` | `src/protocol.rs` | message layer |
| `platform` (alias of `downstream::provider`), `ImProvider`, `ProviderQuirks`, `detect_provider`, `provider_from_version_info` | `src/downstream/provider.rs` | one shared IM-provider capability table for every OneBot v11 code path, on either side of the link |
| `private_api::{PRIVATE_ACTIONS, STANDARD_OB11_ACTIONS, ProviderId, ActionLookup, lookup, is_known_private}` | `src/downstream/private_api.rs` | private-action ownership table |
| `translate_event`, `translate_action`, `CHANNEL_DIRECT`, `satori_translate::element` | `src/satori_translate/` | Satori <-> OneBot v11 translation |
| `escape_cq`, `constant_time_eq`, `check_inbound_token`, `jitter`, `next_request_id` | `src/shared.rs` | helpers that used to be duplicated in several places |
| `UNSUPPORTED_ACTION_RETCODE` (`1404`) | `src/lib.rs` | the "action unsupported on this platform" retcode |
| `LinkError` | `src/lib.rs` | link-level error codes (declared; see [section 9](#9-known-limitations)) |

### 1.4 Package metadata and dependencies

`Cargo.toml`, verbatim:

| Key | Value |
|-----|-------|
| `name` | `nyanyabot-connect` |
| `version` | `0.1.0` |
| `edition` | `2024` |
| `license` | `MIT` |
| `publish` | `false` |
| `description` | `NyaNyaBot 的客户端侧协议桥：以自定义加密协议连接宿主，对外提供 OneBot / Milky / Satori` |
| `[[bin]]` | `name = "nyanyabot-connect"`, `path = "src/main.rs"` (the library is the implicit `src/lib.rs`) |

`[dependencies]` exactly as written:

| Crate | Version | Features as declared |
|-------|---------|----------------------|
| `tokio` | `1` | `["full"]` |
| `serde` | `1` | `["derive"]` |
| `serde_json` | `1` | — |
| `snow` | `0.10` | `default-features = false`, `["use-curve25519", "use-chacha20poly1305", "use-blake2", "use-sha2", "use-getrandom", "std"]` |
| `base64` | `0.22` | — |
| `anyhow` | `1` | — |
| `async-trait` | `0.1` | — |
| `axum` | `0.8` | `["ws"]` |
| `tokio-tungstenite` | `0.26` | `default-features = false`, `["connect", "handshake"]` |
| `futures-util` | `0.3` | `default-features = false`, `["sink", "std"]` |
| `tracing` | `0.1` | — |
| `tracing-subscriber` | `0.3` | `["env-filter"]` |

`[dev-dependencies]`: `tokio = { version = "1", features = ["full"] }`, `tempfile = "3"`.
`Cargo.lock` is committed and pins the full graph (there is no workspace; this is a standalone
package).

**Being used by the host.** NyaNyaBot depends on this crate as a path dependency — in the host's
`crates/nyanyabot/Cargo.toml`:

```toml
# Connect 协议的消息层与 Noise 加密层由客户端桥与宿主共用。
# 放在 Connect 仓库而不是本仓库，是为了让「协议定义」只有一个真源：
# 两侧各自复制一份迟早会漂移。
nyanyabot-connect = { path = "../../../NyaNyaBotConnect" }
```

That relative path is why the two repositories have to sit next to each other on disk:
`<parent>/NyaNyaBot/crates/nyanyabot` resolves `../../../NyaNyaBotConnect` to
`<parent>/NyaNyaBotConnect`. Building the host therefore requires this checkout to be a sibling of
the host repository. (Consuming this crate does not require the host to be present.)

---

## 2. Architecture and data flow

### 2.1 Startup order

`src/main.rs` (`run()`), in this exact order:

1. `Config::load(path)` — read and deserialize the JSON config file.
2. Create an **unbounded** event channel, build the downstream for `downstream.kind`, and `spawn()`
   its event loop. Events produced now queue up in the channel; they are not lost if the upstream is
   not connected yet.
3. `tokio_tungstenite::connect_async(upstream.url)` -> `WsByteStream` -> `session::handshake(...)`
   as the Noise initiator.
4. `session::spawn_session(...)` — one write task and one read task on the split stream.
5. Send `control/hello` carrying the current bot list.
6. Start a **bot watcher**: every 2 seconds it snapshots `downstream.bot_ids()` and re-sends
   `control/hello` whenever the list changes. This exists because bot identification
   (`get_login_info`) completes asynchronously after the connection is established, so the very
   first `hello` can be emitted before any bot is known.
7. Start the optional Web status panel.
8. Forward loop: pop events off the channel, stamp `self_id`, send `event` upstream. When this loop
   ends (the upstream write channel is gone), the process exits.

### 2.2 Message flow

```text
downstream event  ->  EventSink closure  ->  mpsc channel  ->  event{self_id, event}  ->  upstream
upstream call{id, action, params}  ->  tokio::spawn  ->  Downstream::call()  ->  reply{id, status, retcode, msg, data}
downstream status  ->  control/hello (initially and on every bot-list change)
upstream control/ping  ->  control/pong
```

`Downstream::call` distinguishes two failure classes on purpose (`src/downstream/mod.rs`,
`src/bridge.rs`):

* `Err(..)` **only** for transport-level failure. The bridge turns it into
  `reply{status:"failed", retcode:-1, msg:<error text>}`.
* Business failure (not logged in, bad parameter, unsupported action) is returned as
  `Ok({"status":"failed","retcode":<code>,...})` and passed through verbatim, so the host sees the
  protocol implementation's own retcode instead of being tricked into retrying.

Each incoming `call` is dispatched in its own `tokio::spawn`, so a slow action does not block the
read loop (`src/session.rs`).

### 2.3 Wire format

```text
WebSocket binary frame(s)
  -> u32 big-endian length prefix + Noise ciphertext          (max 65535 bytes)
       -> plaintext = UTF-8 JSON, one `Message` from src/protocol.rs   (max 65519 bytes)
```

* Before the handshake, the initiator writes **8 raw bytes of `key_id`** in plaintext. Both sides use
  it to look up `(peer static public key, PSK)`.
* Handshake messages (`m1`, `m2`) are each length-prefixed with `u32 BE` (`src/session.rs`).
* With the `WsByteStream` adapter in use, every `AsyncWrite::write_all` becomes exactly one WebSocket
  binary frame, so the key_id, each length prefix and each payload may arrive as separate frames.
  The reader is byte-oriented and reassembles by length prefix, so implementations must not assume
  "one frame == one message".
* `src/wsstream.rs` is the `WebSocketStream` -> `AsyncRead + AsyncWrite` adapter; only
  `Binary` and `Close` frames are meaningful, everything else is skipped.

### 2.4 Message layer

`src/protocol.rs`, tagged by the `kind` field in snake_case; every variant carries `v`
(`PROTOCOL_VERSION = 1`):

| `kind` | Direction | Fields | Notes |
|--------|-----------|--------|-------|
| `call` | host -> Connect | `id`, `self_id`, `action`, `params` | one API invocation |
| `reply` | Connect -> host | `id`, `status`, `retcode`, `msg`, `data` | `id` echoes the call |
| `event` | Connect -> host | `self_id`, `event` | `event` must already be OneBot v11 shaped |
| `control` | both | `op`, optional `id`/`bots`/`reason` | `op` in `ping`/`pong`/`hello`/`rekey`/`bye` |
| `frag` | both | `msg_id`, `seq`, `total`, `data` | `data` is base64 of one plaintext chunk |

Required fields in `event` payloads (downstream implementations are responsible for filling them,
`src/downstream/mod.rs`): `post_type`, `message_type`, `self_id`, `time`, `user_id`, and for message
events also `group_id`, `message`, `raw_message` (CQ codes) and `real_seq`.
`raw_message` is a hard dependency — command matching against `[CQ:at,...]` never fires without it —
and `real_seq` is the de-duplication key.

`control/hello` carries `BotDescriptor{self_id, protocol, nickname}`; `protocol` is the kind name
(`onebot`/`milky`/`satori`) and `nickname` is currently always the empty string
(`bridge::hello_from_downstream`).

### 2.5 Encryption

`src/crypto.rs` implements `Noise_KKpsk0_25519_ChaChaPoly_BLAKE2s` via `snow` 0.10 (features trimmed
to Curve25519 + ChaCha20-Poly1305 + BLAKE2s + SHA2 + getrandom):

* 1 RTT, mutually authenticated, neither static key ever goes on the wire.
* 32-byte static private key, 32-byte remote static public key, and a **32-byte PSK per Connect <->
  host pairing**, mixed into message 1 (`psk0`).
* `KKpsk0` was chosen over `XXpsk3` deliberately: with `XXpsk3` the responder's PSK must be fixed
  before the handshake, which forces a single global token on the host; the `key_id` prefix plus
  `KKpsk0` is what makes per-pairing secrets possible.
* Automatic key rotation is **counter driven**: after every `2^20` messages
  (`DEFAULT_REKEY_AFTER`) each direction rekeys on its own, using the message sequence number as the
  shared timeline, so no in-band negotiation and no race window. Both peers must use the same
  threshold (`Transport::set_rekey_after` exists for tests; a mismatch breaks decryption — there is
  a regression test for it).
* `Transport` is `Mutex`-wrapped in `spawn_session`: Noise requires strict per-direction frame
  ordering, so encryption/decryption holds the lock only for the duration of one frame.
* Hard rule, stated in `src/crypto.rs` and `src/downstream/onebot.rs`: **a `call` is never replayed
  after the link drops.** `send_group_msg` may already have been delivered; a duplicate message is
  worse than one visible failure.

### 2.6 Fragmentation

`src/fragment.rs` + `Message::Frag`. Anything larger than `MAX_PLAINTEXT_FRAME` (65519 bytes) — large
base64 images, long texts, big member lists — is split on the write path and reassembled on the read
path:

* chunk size `FRAGMENT_CHUNK_SIZE` = 16 KiB of plaintext, base64 encoded per chunk;
* reassembly is out-of-order tolerant and idempotent for duplicate pieces;
* resource caps against a malicious peer: at most `MAX_PENDING_MESSAGES` = 16 incomplete messages,
  `MAX_PENDING_BYTES` = 8 MiB of buffered plaintext, `PENDING_TTL` = 60 s per message. Over the limit
  the oldest pending message is dropped and counted in `Reassembler::dropped()`.
* pieces with `seq >= total`, `total == 0`, inconsistent `total` for the same `msg_id`, or
  non-base64 payloads are rejected.

---

## 3. Supported downstreams and protocol matrix

### 3.1 Matrix

`downstream.kind` selects the adapter (`main::build_downstream`):

| `kind` | Transport | Listener | Action call path | Event path | Extra required config |
|--------|-----------|----------|------------------|------------|-----------------------|
| `onebot` (forward WS) | OneBot v11 over WebSocket, Connect dials out | protocol side | same WS, `{"action","params","echo"}` | same WS | `downstream.url` |
| `onebot` (multi form) | reverse WS and/or HTTP API and/or HTTP Webhook | Connect (reverse WS, webhook) / protocol side (HTTP API) | `http_api_base` preferred, else reverse WS with `echo` | reverse WS and/or `POST /` webhook | at least one of `reverse_ws_listen`, `http_api_base`, `http_webhook_listen` |
| `milky` | Milky: WS for events, HTTP for API | protocol side | `POST {endpoint}/api/{action}` | `ws://{host}:{port}/event` | `downstream.endpoint` |
| `satori` | Satori: WS for events, HTTP for API | protocol side | `POST {endpoint}/v1/{action}` with `Satori-Platform`, `Satori-User-ID` | `ws://{host}:{port}/v1/events`, `{"op":3}` identify frame | `downstream.endpoint` and `downstream.platform` |

For `kind = "onebot"`, the multi form is chosen as soon as **any** of the three multi fields is
non-empty; in that case `downstream.url` is ignored (`src/main.rs`).

The WebSocket links that Connect dials itself — the OneBot forward WS, the Milky event WS and the
Satori event WS — reconnect with exponential backoff `1 s -> 60 s`, doubled per attempt, with
±20 % jitter (`shared::jitter`) so that many Connects restarting at once do not spike the protocol
implementation. The HTTP request paths (Milky, Satori, OneBot HTTP API) are one request per call with
the same 30 s timeout and are never retried. Action-call timeout is 30 s everywhere
(`CALL_TIMEOUT` / `HTTP_TIMEOUT`).

### 3.2 `onebot` forward WebSocket (`src/downstream/onebot.rs`)

* Connects to `downstream.url` (`ws://...`), adding `Authorization: Bearer <access_token>` when
  `access_token` is non-empty.
* Request/response correlation is the OneBot v11 `echo` field: a frame with an `echo` and **no**
  `post_type` is a response; anything with `post_type` is an event.
* Right after connecting it issues `get_login_info` (3 s budget, best effort) to learn `self_id`,
  then `get_version_info` to identify the provider implementation.
* On disconnect the outgoing channel is cleared and **all in-flight calls are dropped, not queued**.
* Only one `self_id` slot: a second account on the same endpoint replaces the first.
* The WebSocket client is built without TLS features, so `wss://` is not available (see
  `Cargo.toml`: "仅 ws://，wss 由反代终止").

### 3.3 `onebot` multi form (`src/downstream/onebot_multi.rs`)

The four OneBot v11 transports and their directions:

| Form | Who listens | Carries |
|------|-------------|---------|
| forward WS | protocol side | events + calls (implemented by `onebot.rs`, not by `OneBotMulti`) |
| reverse WS | **Connect** | events + calls |
| HTTP API | protocol side | calls only |
| HTTP Webhook | **Connect** | events only |

* `reverse_ws_listen` is a `SocketAddr` (`0.0.0.0:6700`), served with axum; the upgrade endpoints are
  `/` and `/onebot/v11/ws`. Inbound frames are classified exactly like the forward WS.
  The upgrade request is **not** authenticated (see [section 9](#9-known-limitations)).
* `http_api_base` must start with `http://`; requests are `POST {base}/{action}` with
  `Authorization: Bearer <access_token>` when set. Outbound calls prefer this over the reverse WS
  because it is stateless.
* `http_webhook_listen` is a `SocketAddr`; the endpoint is `POST /`, authenticated with
  `Authorization: Bearer <token>` or `?access_token=<token>` when `access_token` is set
  (`shared::check_inbound_token`, constant-time compare). Replies: `204` accepted, `401` bad token,
  `400` unparseable JSON.
* Reverse WS bookkeeping uses a connection id so that an old connection exiting cannot clear the
  session entry belonging to a newer connection (regression test `old_connection_exit_does_not_clobber_new_session`).
* Provider detection is **lazy**: the first `call()` triggers `get_version_info` once, then the
  capability table is applied to subsequent calls.
* `spawn()` fails with `onebot: 至少需要一种形态（reverse_ws / http_api / http_webhook）` when
  nothing except an empty config was given.

### 3.4 `milky` (`src/downstream/milky.rs`)

Milky differs from OneBot in three ways that the implementation encodes explicitly:

1. its WebSocket carries events only — every API call must go over
   `POST {endpoint}/api/{action}`;
2. business failures are still HTTP 200, so the `retcode` decides;
3. responses have action-specific outer wrappers (`{"group": {...}}`) and are passed through
   unchanged.

The HTTP client is a minimal hand-written HTTP/1.1 `POST` over `tokio::net::TcpStream` (no hyper)
with `Connection: close`, so only plaintext `http://` endpoints work; `https://` is rejected by the
call path with `milky: only plain http:// endpoint is supported (TLS via reverse proxy)`.
A non-200 status is normalized to `{"status":"failed","retcode":-<status>,...}`.
The event URL is derived from the endpoint: `http://127.0.0.1:3010` -> `ws://127.0.0.1:3010/event`.
`self_id` is taken from the `self_id` field of incoming events.

### 3.5 `satori` (`src/downstream/satori.rs`, `src/satori_translate/`)

Two requirements without which LLBot-style Satori endpoints do not connect at all:

1. every HTTP request must carry `Satori-Platform` **and** `Satori-User-ID` (the bot account);
2. immediately after the WebSocket handshake Connect sends the identify frame `{"op":3}`, otherwise
   no events are delivered.

Behaviour:

* HTTP: `POST {endpoint}/v1/{action}`, plaintext `http://` only, same normalization as Milky;
* WS: derived `ws://{host}:{port}/v1/events`; only frames with `op == 0` and a `body` are processed;
* inbound events are translated to OneBot v11 by `satori_translate::translate_event` before being
  forwarded upstream; unrecognized Satori types are emitted as `meta_event` with `_native` preserved
  rather than dropped;
* `downstream.user_id` seeds the bot list immediately (`bot_ids()` returns it when non-zero), so
  `hello` is meaningful before the first event;
* `Satori-Platform` is a free-form string, usually the implementation name (e.g. `LLBot`).

The translation layer is deliberately strict about Satori's real wire behaviour, not the type
declarations
(`src/satori_translate/mod.rs`): `@satorijs/core` rewrites `session.type` before dispatch, so the
online value is `message-created` and `message` never appears; several emitted types
(`login-added`, `channel-removed`, `message-update`, `interaction/button`, ...) are not declared in
`@satorijs/protocol`. Aliases are accepted in pairs and unknown types are preserved.

Satori IDs are strings; OneBot IDs are `i64`. Numeric IDs are parsed as-is, non-numeric IDs are
folded with a stable 63-bit FNV-1a hash, and the original strings are also emitted as
`message_id_str` / `channel_id_str`.

Message content uses the XHTML-ish Satori element syntax (`src/satori_translate/element.rs`, aligned
with `@satorijs/element@3.2.0`): attribute values are always strings, a `text` element serializes to
escaped plain text, and childless elements serialize self-closed. Segment <-> element mapping and the
degradations are visible in `segment_to_element` / `push_segments`; `forward`/`node` segments are
dropped (Satori has no merged-forward concept) and `face`, `json`, `xml`, `markdown`, `mface`, `dice`,
`rps`, `shake`, `poke` degrade to text with a logged warning.

Action translation (`translate_action`) maps `send_msg`, `send_group_msg`, `send_private_msg`,
`send_group_forward_msg`/`send_forward_msg` (degraded to a plain message), `get_msg`, `delete_msg`,
`get_group_info`, `get_group_list`, `get_group_member_info`, `get_group_member_list`,
`get_stranger_info`, `get_login_info`, `get_friend_list`, `delete_friend`, `set_msg_emoji_like`, and
errors out for `set_group_card`, `set_group_ban` and any unmapped action.
**Note:** `SatoriDownstream::call` posts the OneBot action name straight to `/v1/{action}` — see
[section 9](#9-known-limitations).

### 3.6 Provider detection and capability gating (`src/downstream/provider.rs`)

`detect_provider()` matches the reported name case-insensitively as a substring:

| Match | `ImProvider` | Notes |
|-------|--------------|-------|
| `napcat` | `NapCat` | OneBot v11, all four transports |
| `llbot`, `lucky`, `llonebot` | `LuckyLillia` | OneBot 11 + Milky + Satori, large LLOneBot-derived extension set |
| `snowluma`, `snow` | `SnowLuma` | TypeScript interop runtime |
| `pico` | `PicoOnebot` | Android native, very lightweight |
| `lagrange` | `Lagrange` | speaks Milky rather than OneBot 11 |
| anything else / empty | `Unknown(name)` | never rejected: OneBot is an open standard |

`provider_from_version_info()` reads `app_name`, `impl_name`, `implementation` or `name`, at the top
level or inside `data`.

`ProviderQuirks::supports(action)` is applied **locally, before any network request**, and a blocked
action returns `{"status":"failed","retcode":1404,"msg":"action '<a>' is not supported by <provider>"}`:

* `PicoOnebot`: group administration (`set_group_ban`, `set_group_whole_ban`, `set_group_admin`,
  `set_group_card`, `set_group_special_title`, `set_group_kick`, `del_group_ban`) and poke
  (`group_poke`, `friend_poke`, `poke`, `send_poke`) are blocked;
* `Lagrange`: `events_stable = false`, which produces a warning at startup
  ("该提供者部分事件类型仍在实现中，事件流可能不完整");
* every other provider, including `Unknown`, is assumed fully capable — the design preference is to
  let the protocol implementation refuse a request rather than block a working action locally.

`src/downstream/private_api.rs` adds a third layer: an ownership table of private, non-standard
actions. At this revision it holds **65** standard OneBot v11 actions (including go-cqhttp
de-facto extensions) and **155** private action entries: 98 NapCat-only, 23 LuckyLillia-only, 34
shared by both. `lookup()` returns `Standard` / `PrivateSupported` / `PrivateUnsupported` /
`Unknown`, and only `PrivateUnsupported` blocks. Actions absent from the table are always passed
through. `PicoOnebot` claims no private actions; `SnowLuma`'s action list was unreachable, so no
SnowLuma private actions are recorded at all.

This gating applies to the **OneBot** downstreams only. `MilkyDownstream` and `SatoriDownstream`
never probe and never consult the table (their `provider()` stays at the trait default).

---

## 4. Quick start

### 4.1 Build

```bash
git clone https://github.com/xiaocaoooo/NyaNyaBotConnect.git
cd NyaNyaBotConnect
cargo build --release
# binary: target/release/nyanyabot-connect
```

Requirements: a Rust toolchain that supports Edition 2024 (this repository was verified with
`rustc 1.100.1`), and network or a warm cargo cache for the dependencies listed in `Cargo.toml`
(tokio, serde, snow, base64, anyhow, async-trait, axum with the `ws` feature, tokio-tungstenite,
futures-util, tracing, tracing-subscriber).

### 4.2 Generate a keypair (first-time pairing)

```bash
./target/release/nyanyabot-connect keygen
```

```text
# NyaNyaBotConnect 静态密钥对（Curve25519）
# private_key 写入本机配置；public_key 交给 NyaNyaBot 侧登记。
private_key = "<base64, 32 bytes>"
public_key  = "<base64, 32 bytes>"

# 两侧配置需填入同一个 key_id 与 psk。
```

Put `private_key` in this side's config, hand `public_key` to whoever registers the peer on the host,
and make sure both sides use the **same** `key_id` and the **same** `psk`.

### 4.3 Write the config

Minimal OneBot forward-WebSocket setup:

```json
{
  "upstream": {
    "url": "ws://127.0.0.1:9443/connect",
    "key_id": "0011223344556677",
    "private_key": "<base64>",
    "remote_public_key": "<base64>",
    "psk": "<base64>"
  },
  "downstream": { "kind": "onebot", "url": "ws://127.0.0.1:3001" }
}
```

### 4.4 Run

```bash
RUST_LOG=info ./target/release/nyanyabot-connect run ./config.json
```

A successful start logs (in order) `nyanyabot-connect starting`, `上游握手完成`,
and `桥接就绪`; the process then stays in the event-forwarding loop.

---

## 5. Configuration reference

The config file is a single JSON document whose path is the **only** way to configure the process:
there are no command-line overrides, and — apart from `RUST_LOG` — **no environment variables are
read** (`Config::load` in `src/config.rs`).

### 5.1 Top level

| Key | Required | Default | Meaning |
|-----|----------|---------|---------|
| `upstream` | yes | — | host connection parameters |
| `downstream` | yes | — | IM protocol-side parameters |
| `webui` | no | absent = disabled | status panel |

A missing `upstream`, `downstream`, or `downstream.kind` makes deserialization fail with
`invalid config '<path>'`.

### 5.2 `upstream.*`

| Field | Default | Valid value | Enforced by |
|-------|---------|-------------|-------------|
| `url` | none (required) | WebSocket URL of the host's Connect endpoint, e.g. `ws://127.0.0.1:9443/connect`. Not validated by this crate; passed to `connect_async`. The compiled client has no TLS, so `wss://` fails. | `main.rs` |
| `key_id` | none (required) | exactly 16 hex characters -> 8 raw bytes. Surrounding whitespace is trimmed; upper-case is accepted. Both sides must agree; it is transmitted in **plaintext** before the handshake and is not a secret. | `Config::key_id_bytes` (`config.rs`) |
| `private_key` | none (required) | base64 of exactly 32 bytes — this side's Noise static private key | `b64()` then `crypto::check_len` |
| `remote_public_key` | none (required) | base64 of exactly 32 bytes — the **host's** Noise static public key | same |
| `psk` | none (required) | base64 of exactly 32 bytes — the per-pairing pre-shared key | same |

Base64 decoding uses the standard alphabet. A wrong length or non-base64 input fails with a message
naming the field (`psk is not valid base64`, `psk must be 32 bytes, got N`, ...).

### 5.3 `downstream.*`

Every field below except `kind` is optional with an empty-string (or `0`) default; which ones matter
depends on `kind`.

| Field | Default | Used by | Meaning |
|-------|---------|---------|---------|
| `kind` | none (required) | all | `onebot` \| `milky` \| `satori`. Anything else aborts startup: `未知 downstream.kind：<x>（支持 onebot / milky / satori）` |
| `url` | `""` | `onebot` (forward) | `ws://` endpoint of the protocol side. Required when no multi-form field is set, otherwise startup fails with `downstream.kind=onebot 需要配置 url`. Ignored when a multi-form field is set. |
| `endpoint` | `""` | `milky`, `satori` | HTTP base, e.g. `http://127.0.0.1:3010`. Required for these kinds. The WS event URL is derived from it. |
| `platform` | `""` | `satori` | value of the `Satori-Platform` request header, usually the implementation name. Required for `satori`. |
| `user_id` | `0` | `satori` | value of the `Satori-User-ID` header (the bot account). Non-zero also seeds `bot_ids()` so `hello` is populated before the first event. |
| `access_token` | `""` | all | sent as `Authorization: Bearer <token>` on: the OneBot forward WS handshake, OneBot HTTP API calls, Milky WS + HTTP, Satori WS + HTTP. Validated **inbound** only on the HTTP Webhook. Empty means "no authentication". |
| `reverse_ws_listen` | `""` | `onebot` multi | `SocketAddr` to listen on for reverse WebSocket connections (`0.0.0.0:6700`). Not a URL. |
| `http_api_base` | `""` | `onebot` multi | HTTP API root of the protocol side, `http://` only (`http://127.0.0.1:5700`). Preferred outbound path. |
| `http_webhook_listen` | `""` | `onebot` multi | `SocketAddr` to receive pushed events on `POST /` (`0.0.0.0:5701`). |

### 5.4 `webui.*`

| Field | Default | Meaning |
|-------|---------|---------|
| `listen_addr` | `""` (panel disabled) | `SocketAddr` for the read-only status panel, e.g. `127.0.0.1:9099`. A value that does not parse as `SocketAddr` logs `webui 启动失败` and the bridge keeps running. |

### 5.5 Examples per downstream

OneBot with all inbound/outbound forms combined (recommended when the protocol side offers an HTTP
API):

```json
{
  "upstream": { "url": "ws://127.0.0.1:9443/connect", "key_id": "0011223344556677",
                "private_key": "<base64>", "remote_public_key": "<base64>", "psk": "<base64>" },
  "downstream": {
    "kind": "onebot",
    "reverse_ws_listen": "0.0.0.0:6700",
    "http_api_base": "http://127.0.0.1:5700",
    "http_webhook_listen": "0.0.0.0:5701",
    "access_token": "shared-secret"
  },
  "webui": { "listen_addr": "127.0.0.1:9099" }
}
```

Milky (Lagrange `V2` style):

```json
{ "downstream": { "kind": "milky", "endpoint": "http://127.0.0.1:3010", "access_token": "" } }
```

Satori (LLBot style):

```json
{
  "downstream": {
    "kind": "satori", "endpoint": "http://127.0.0.1:5600",
    "platform": "LLBot", "user_id": 100012345, "access_token": ""
  }
}
```

(`upstream` is required in every case; it is elided above for readability.)

---

## 6. Running and logging

### 6.1 Command line

```text
nyanyabot-connect keygen              generate a static Curve25519 keypair (first pairing)
nyanyabot-connect run <config.json>   start the bridge
nyanyabot-connect help | --help | -h  print usage and a minimal config example
```

No argument behaves like `help`. An unknown subcommand prints `未知命令：<x>`, then the usage, and
exits with status `2`. `run` without a path fails with
`用法：nyanyabot-connect run <config.json>`.

### 6.2 Log output

Logging is `tracing_subscriber::fmt()` with an `EnvFilter` built from `RUST_LOG`, defaulting to
`info` when the variable is unset or invalid. Messages are mixed Chinese and English and are matched
by tests, so treat them as human-facing, not machine-parsable.

Useful lines:

| Level | Message | Meaning |
|-------|---------|---------|
| info | `nyanyabot-connect starting` (fields `upstream`, `downstream`) | config loaded, startup begun |
| info | `onebot downstream: connected` / `milky downstream: ws connected` / `satori downstream: ws connected and identified` | downstream link up |
| info | `onebot downstream: bot identified` (field `self_id`) | `get_login_info` succeeded |
| info | `onebot downstream: provider identified` (field `provider`) | provider detection result |
| warn | `onebot downstream: provider stability note` | provider flagged as having incomplete events |
| info | `上游握手完成` | Noise handshake done |
| info | `bot watcher: 列表变化，重发 control/hello` | bot list changed, `hello` resent |
| info | `webui 已启动` (field `addr`) | status panel listening |
| info | `桥接就绪` | forwarding loop entered |
| debug | `onebot downstream: reconnecting` (field `secs`) | next retry after backoff |
| warn | `上游已断开` / `事件通道结束，进程退出` | the upstream write path failed; the process is about to exit |

`RUST_LOG=nyanyabot_connect=debug` shows retry scheduling; `RUST_LOG=debug` is what the integration
test uses.

### 6.3 Reconnection scope

| Link | Reconnects? | Policy |
|------|-------------|--------|
| upstream (to NyaNyaBot) | **no** | a failed `emit_event` breaks the forwarding loop, `run()` returns `Ok(())`, and the process **exits with status 0**. Restarting is the supervisor's job. |
| OneBot forward WS | yes | 1 s -> 60 s doubling, +/-20 % jitter |
| OneBot reverse WS / webhook | listening sockets | bind failure logs `bind failed` and that listener simply stops; the process keeps running |
| Milky event WS | yes | 1 s -> 60 s doubling, +/-20 % jitter |
| Satori event WS | yes | 1 s -> 60 s doubling, +/-20 % jitter |
| Milky / Satori / OneBot HTTP API | n/a | one request per call, 30 s timeout, no retry by design (no replay of calls) |

Because a dropped upstream link terminates the process, run Connect under a supervisor, e.g.
systemd `Restart=always`, and expect a fresh Noise handshake and a fresh `control/hello` after each
restart.

### 6.4 Status panel

Enabled by a non-empty `webui.listen_addr`. Read-only by design — Connect sits at the edge, next to
the IM protocol side, and a writable admin surface there would only widen the attack surface.

| Route | Content |
|-------|---------|
| `GET /` | HTML card: upstream URL and connection state, downstream kind, bot list, uptime / forwarded-event counter, pretty-printed sanitized config |
| `GET /api/status` | JSON: `upstream.{url,connected}`, `downstream.{kind,bots}`, `stats.{uptime_secs,events_forwarded,calls_handled}`, `config` |

The config summary is built in `main.rs` from exactly four keys — `upstream_url`,
`downstream_kind`, `downstream_url`, `downstream_endpoint`. `private_key`, `remote_public_key`, `psk`
and `access_token` are deliberately never handed to the panel. All interpolated values are HTML
escaped.

---

## 7. Testing

```bash
cargo test            # 169 tests at this revision
cargo test --lib      # unit tests only
cargo test --test dual_process_e2e
```

Composition at commit `6700915`: 166 unit tests inside the modules, 3 integration tests in
`tests/dual_process_e2e.rs`. `tests/dual_process_e2e.rs` is the only file under `tests/`.

| Test target | Tests | Notes |
|-------------|-------|-------|
| `cargo test --lib` | 166 | `#[cfg(test)] mod tests` inside 17 of the 20 files under `src/` |
| `cargo test --bin nyanyabot-connect` | 0 | `src/main.rs` carries no unit tests at this revision |
| `cargo test --test dual_process_e2e` | 3 | the only integration-test file |
| doc tests | 0 | no documented example is compiled as a test |

Unit tests per file:

| File | Tests | File | Tests |
|------|-------|------|-------|
| `src/satori_translate/mod.rs` | 20 | `src/protocol.rs` | 8 |
| `src/downstream/provider.rs` | 17 | `src/downstream/milky.rs` | 7 |
| `src/shared.rs` | 15 | `src/downstream/satori.rs` | 7 |
| `src/downstream/private_api.rs` | 14 | `src/downstream/onebot.rs` | 5 |
| `src/downstream/onebot_multi.rs` | 12 | `src/lib.rs` | 3 |
| `src/fragment.rs` | 12 | `src/webui.rs` | 3 |
| `src/crypto.rs` | 11 | `src/session.rs` | 2 |
| `src/satori_translate/element.rs` | 11 | `src/main.rs` | 0 |
| `src/config.rs` | 10 | `src/downstream/mod.rs` | 0 |
| `src/bridge.rs` | 9 | `src/wsstream.rs` | 0 |
| | | **unit subtotal** | **166** |

`src/config.rs` tests use `tempfile` (the only dev-dependency beyond `tokio`) to exercise
`Config::load` against real files.

Notable coverage rather than a flat list:

* **Crypto** — full KKpsk0 handshake, bidirectional traffic, replay rejection, PSK mismatch,
  counter-driven rekey staying in sync across several rotation points, mismatched thresholds
  *failing* to decrypt, oversized plaintext refusal, key length validation, refusing
  `into_transport()` on an unfinished handshake.
* **Fragmentation** — round-trip of a 200 KB message, out-of-order and duplicate pieces,
  `seq`/`total` validation, pending-message and pending-byte caps, interleaved messages.
* **Bridge** — business failure passed through with its original retcode, transport error mapped to
  `retcode: -1`, `hello` built from the downstream bot list, `msg`/`message` key aliasing.
* **OneBot multi** — real sockets on ephemeral 127.0.0.1 ports: reverse-WS round trip (event in, call
  out), webhook token enforcement (`401` then `204`, and the event really arriving), lazy provider
  detection followed by local `1404` gating that provably sends nothing to the peer, and the
  old-connection-cannot-clobber-new-session regression.
* **Provider / private API tables** — name-variant detection, nested `data` shapes, per-platform
  quirks, "no platform may block basic send/receive actions", table-size guards,
  no-shadowing and no-duplicate invariants.
* **Satori translation** — event classification including alias forms, direct-channel-to-`private`
  mapping, recall/reaction/guild-membership/login mappings, unknown types preserved as `meta_event`,
  action mapping, forward-message degradation, segment/element round-trips, CQ-code synthesis and
  re-parsing, ID hashing stability.

`tests/dual_process_e2e.rs` is the only test that starts the **real binary**
(`env!("CARGO_BIN_EXE_nyanyabot-connect")` as a child process), which is what makes it cover things
an in-process test cannot: CLI argument handling, real `config.json` deserialization, process
startup/lifetime, exit codes and stderr. What it checks:

1. `connect_binary_starts_and_handshakes` — an in-process mock host listens on a real TCP socket,
   performs the WebSocket upgrade, reads the 8-byte `key_id`, completes the KKpsk0 handshake **as the
   responder**, and asserts the first decrypted message is `control/hello`. The downstream in the
   generated config points at `ws://127.0.0.1:1` on purpose: the process must still complete the
   upstream handshake while its downstream loop keeps retrying.
2. `invalid_config_exits_nonzero` — `key_id: "abcd"` must produce a non-zero exit and a stderr
   mentioning `key_id` or `Error`.
3. `help_subcommand_succeeds` — `help` exits `0` and prints `nyanyabot-connect`.

The mock host is intentional: a real NyaNyaBot binary needs a full config, plugins and possibly a
database, while the host side of this link only needs the Noise responder and the frame pump. So the
test is "real Connect process, same-protocol mock host".

Because several tests bind localhost ports, the test environment must allow listening sockets.

---

## 8. Project layout

```text
Cargo.toml                      package + dependency manifest (edition 2024, publish = false)
Cargo.lock                      locked dependency graph
README.md / README_zh.md        this document (English / Chinese, same structure)
src/
  main.rs                       CLI (keygen/run/help), startup sequence, downstream factory,
                                bot watcher, event forwarding loop
  lib.rs                        module tree, shared re-exports, LinkError, UNSUPPORTED_ACTION_RETCODE
  config.rs                     UpstreamConfig / DownstreamConfig / WebUiConfig, key_id + base64 parsing
  protocol.rs                   message layer: call/reply/event/control/frag, version + size constants
  crypto.rs                     Noise KKpsk0 handshake, Transport seal/open, counter-driven rekey, keygen
  session.rs                    initiator handshake, read/write loops, ping->pong, call dispatch
  wsstream.rs                   WebSocketStream -> AsyncRead + AsyncWrite adapter
  fragment.rs                   fragmentation + Reassembler with memory/time caps
  bridge.rs                     event wrapping, call -> reply mapping, hello construction
  shared.rs                     escape_cq, constant_time_eq, check_inbound_token, jitter, next_request_id
  webui.rs                      read-only status panel (axum)
  downstream/
    mod.rs                      Downstream trait, EventSink, DownstreamKind
    onebot.rs                   OneBot v11 forward WebSocket client
    onebot_multi.rs             OneBot v11 reverse WS server, HTTP API client, HTTP Webhook server
    milky.rs                    Milky: WS events + hand-written HTTP/1.1 API client
    satori.rs                   Satori: WS events (op 3 identify) + HTTP API client
    provider.rs                 ImProvider detection + ProviderQuirks capability gating
    private_api.rs              standard action list and private-action ownership table
    satori_translate.rs         an earlier Satori -> OneBot translation; no `mod` declaration names it,
                                so it is not compiled (src/satori_translate/ is the one in use)
  satori_translate/
    mod.rs                      Satori -> OneBot event translation, OneBot -> Satori action translation,
                                CQ-code <-> element helpers, ID folding
    element.rs                  Satori element model (XHTML-style string syntax) codec
tests/
  dual_process_e2e.rs           real-process end-to-end against an in-process mock host
```

There is **no** `build.rs`, no code generation, no `config.json` sample file, no `.env` handling, and
no `Dockerfile` / `docker-compose.yml` / CI configuration in this repository.

---

## 9. Known limitations

Each item below was read out of the code at commit `6700915`; nothing here is inferred from naming.

1. **No upstream reconnection.** If the host link dies, the forwarding loop breaks and the process
   exits with status `0`. A supervisor (`Restart=always`, docker `restart: unless-stopped`) is
   mandatory. `LinkError` and its `is_retryable()` helper exist in `src/lib.rs` but are not used by
   any reconnect path.
2. **No TLS anywhere.** The upstream WebSocket client and the OneBot forward WS are compiled without
   TLS features, so `wss://` cannot be used; the hand-written HTTP clients for Milky, Satori and the
   OneBot HTTP API accept only `http://` and fail on `https://`. Note that the WS-URL derivation for
   Milky/Satori strips an `https://` prefix but still produces a plaintext `ws://` URL. Terminate TLS
   in a reverse proxy.
3. **Satori outbound actions are not translated.** `SatoriDownstream::call` posts the OneBot action
   name and OneBot parameters straight to `POST /v1/{action}`; `translate_action()` is exported by
   the library but is not invoked on that path. Inbound Satori events *are* translated.
4. **One bot account per process, per downstream.** `OneBotDownstream`, `OneBotMulti`,
   `MilkyDownstream` and `SatoriDownstream` each store a single `self_id`. Run one Connect process
   per account.
5. **Only `control/ping` is handled.** Connect answers `ping` with `pong` but never sends `ping`
   itself, and `control/rekey` / `control/bye` are defined in the message layer yet never sent or
   handled by this binary (`Transport::rekey()` is documented as usable only on an idle, coordinated
   link; production rotation is counter-driven).
6. **The protocol version is not negotiated.** Every message carries `v`, but nothing validates it on
   receipt, so `VERSION_MISMATCH` cannot be produced.
7. **`hello` bot descriptors have no nicknames** (`nickname` is always `""`), so the host cannot
   display names from it.
8. **Capability gating covers OneBot only.** Milky and Satori never probe, and although
   `src/downstream/mod.rs` documents `get_impl_info` for Milky, no code path calls it.
9. **Inbound events are queued in an unbounded channel.** If the host is slow or wedged, buffering
   grows until the process is restarted; there is no backpressure signal in either direction
   (`LinkError::Backpressure` is unused).
10. **The status panel's counters are partially wired.** `events_forwarded` is incremented in the
    forwarding loop; `calls_handled` is exposed in the JSON and HTML but has no increment site, and
    `upstream_connected` is set once after the handshake and never cleared — so it means "the
    handshake completed", not "the link is currently alive".
11. **The reverse WebSocket endpoint is unauthenticated.** `access_token` is validated on the HTTP
    Webhook (header or query) and sent outbound everywhere, but the reverse-WS upgrade handler does
    not check it. Bind that port to a trusted network.
12. **The hand-written HTTP clients are minimal.** `Connection: close`, one request per connection,
    the body is parsed as JSON immediately after `\r\n\r\n`: chunked transfer encoding, redirects and
    keep-alive are not supported.
13. **No packaging.** No `Dockerfile`, no published image, no CI, no `LICENSE` file (only
    `license = "MIT"` in `Cargo.toml`), and `publish = false`, so this crate is not on crates.io.
    Build from source with `cargo build --release`.
14. **Log strings are unstable.** Mixed-language messages, matched by tests but not intended as an
    interface.

---

## 10. Related repositories

| Repository | Role relative to Connect |
|------------|--------------------------|
| [xiaocaoooo/NyaNyaBot](https://github.com/xiaocaoooo/NyaNyaBot) | the host: receives normalized OneBot-shaped events over the encrypted link, dispatches to plugins, exposes the WebUI. The peer of `upstream.url`. |
| [xiaocaoooo/nyanyabot-proto](https://github.com/xiaocaoooo/nyanyabot-proto) | shared gRPC protocol (`nyanyabot.plugin.v1`) and plugin runtime for NyaNyaBot. **Not** used by this crate — the Connect wire protocol is defined locally in `src/protocol.rs`. |
| [xiaocaoooo/NyaNyaBotConnect](https://github.com/xiaocaoooo/NyaNyaBotConnect) | this repository. |
