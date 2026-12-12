# NyaNyaBotConnect

[NyaNyaBot](https://github.com/xiaocaoooo/NyaNyaBot) 的客户端侧协议桥。

`nyanyabot-connect` 与 IM 协议端（NapCat、LLOneBot/LLBot、Lagrange、LLBot/Satori 兼容实现等）部署在
一起：一侧用 **OneBot v11**、**Milky** 或 **Satori** 与协议端通信；另一侧通过一条 WebSocket 长连接
接入 NyaNyaBot 宿主，链路上跑的是本仓库自定义的 **Noise 加密**消息协议。

所有协议差异都在本进程内完成归一化与加密，宿主自始至终只看到 OneBot v11 形状的事件与 OneBot v11
形状的动作调用。

* crate：`nyanyabot-connect`（二进制 `nyanyabot-connect` + 可复用库），版本 `0.1.0`
* Edition 2024、`license = "MIT"`、`publish = false`（未发布到 crates.io），见 `Cargo.toml`
* 英文文档：[README.md](README.md)（章节结构与本文一一对应）

---

## 1. 定位

### 1.1 角色

本仓库实现的是这条双进程链路中的一个方向：

```text
IM 协议端（NapCat / Milky / Satori / ...）
        ^   OneBot v11（正向 WS、反向 WS、HTTP API、HTTP Webhook）
        |   Milky（WS 收事件 + HTTP /api/{action}）
        |   Satori（WS /v1/events + HTTP /v1/{action}）
        v
  NyaNyaBotConnect   <-- 本仓库
        |  归一化成 OneBot v11 形状 + Noise_KKpsk0 加密 + 分片 + 心跳应答
        v
     NyaNyaBot       <-- 自定义协议跑在一条 WebSocket 上（宿主侧不在本仓库内）
```

本仓库与本文档统一使用下列术语（见 `src/config.rs`、`src/downstream/mod.rs`）：

| 术语 | 含义 | 连接方向 |
|------|------|----------|
| **上游（upstream）** | NyaNyaBot 宿主 | Connect 主动出连（`upstream.url`），Connect 是 Noise 的 **initiator** |
| **下游（downstream）** | IM 协议实现 | 取决于传输形态：Connect 出连（OneBot 正向 WS、Milky、Satori）或 Connect 监听（OneBot 反向 WS、HTTP Webhook） |

Connect 承担 initiator 角色，是因为它通常位于 NAT 之后只能出连（见 `src/session.rs`：
"Connect 通常在 NAT 后，只能出连，所以它做 initiator"）。

### 1.2 它不是什么

* 它**不是** IM 客户端，不持有任何 QQ 账号会话；账号状态全部保留在它下方的协议实现里。
* 它**不是** NyaNyaBot 宿主，也不实现加密协议的宿主侧。Noise 的两个角色都已随库导出
  （`crypto::Handshake::initiator` 与 `crypto::Handshake::responder`，见 `src/crypto.rs`），但二进制
  只会使用 `initiator`；导出 `responder` 是为了让对端（或测试桩）能基于同一套原语构建。
  `tests/dual_process_e2e.rs` 正是用它充当宿主。
* 它**不是** gRPC/protobuf 组件。`Cargo.toml` 与 `Cargo.lock` 中**没有对
  [nyanyabot-proto](https://github.com/xiaocaoooo/nyanyabot-proto) 的任何依赖**：
  `nyanyabot-proto` 定义的是 NyaNyaBot 的*插件* API（`nyanyabot.plugin.v1`），与 Connect 链路无关。
  Connect 的线上协议是手写 JSON over Noise，定义在 `src/protocol.rs`。
* 它**不是**面向任意客户端的通用 OneBot 服务端。它只监听三类端口：OneBot 反向 WebSocket、OneBot
  HTTP Webhook，以及只读状态面板。

### 1.3 库导出面

`src/lib.rs` 声明的公开模块：

```text
pub mod bridge;            pub mod protocol;           pub mod shared;
pub mod config;            pub mod satori_translate;   pub mod webui;
pub mod crypto;            pub mod session;            pub mod wsstream;
pub mod downstream;        pub mod fragment;
pub mod private_api;       // downstream::private_api 的再导出门面
```

并有意把下列内容公开，供宿主复用，避免两侧行为漂移：

| 导出 | 来源 | 用途 |
|------|------|------|
| `Handshake`、`Transport` | `src/crypto.rs` | Noise KKpsk0 握手与加密传输态 |
| `Message`、`ControlOp`、`BotDescriptor`、`PROTOCOL_VERSION` | `src/protocol.rs` | 消息层 |
| `platform`（即 `downstream::provider` 的别名）、`ImProvider`、`ProviderQuirks`、`detect_provider`、`provider_from_version_info` | `src/downstream/provider.rs` | 所有走 OneBot v11 的代码路径（无论 Connect 侧还是宿主侧）共用同一份平台能力表 |
| `private_api::{PRIVATE_ACTIONS, STANDARD_OB11_ACTIONS, ProviderId, ActionLookup, lookup, is_known_private}` | `src/downstream/private_api.rs` | 私有动作归属表 |
| `translate_event`、`translate_action`、`CHANNEL_DIRECT`、`satori_translate::element` | `src/satori_translate/` | Satori 与 OneBot v11 双向翻译 |
| `escape_cq`、`constant_time_eq`、`check_inbound_token`、`jitter`、`next_request_id` | `src/shared.rs` | 此前被复制到多处的公共工具 |
| `UNSUPPORTED_ACTION_RETCODE`（`1404`） | `src/lib.rs` | 「动作在当前平台不支持」的统一失败 retcode |
| `LinkError` | `src/lib.rs` | 链路级错误码（仅有定义，见[第 9 节](#9-已知限制)） |

### 1.4 包元信息与依赖清单

`Cargo.toml`，逐字：

| 键 | 取值 |
|----|------|
| `name` | `nyanyabot-connect` |
| `version` | `0.1.0` |
| `edition` | `2024` |
| `license` | `MIT` |
| `publish` | `false` |
| `description` | `NyaNyaBot 的客户端侧协议桥：以自定义加密协议连接宿主，对外提供 OneBot / Milky / Satori` |
| `[[bin]]` | `name = "nyanyabot-connect"`、`path = "src/main.rs"`（库即隐含的 `src/lib.rs`）|

`[dependencies]` 原样如下：

| crate | 版本 | 声明的 features |
|-------|------|-----------------|
| `tokio` | `1` | `["full"]` |
| `serde` | `1` | `["derive"]` |
| `serde_json` | `1` | — |
| `snow` | `0.10` | `default-features = false`、`["use-curve25519", "use-chacha20poly1305", "use-blake2", "use-sha2", "use-getrandom", "std"]` |
| `base64` | `0.22` | — |
| `anyhow` | `1` | — |
| `async-trait` | `0.1` | — |
| `axum` | `0.8` | `["ws"]` |
| `tokio-tungstenite` | `0.26` | `default-features = false`、`["connect", "handshake"]` |
| `futures-util` | `0.3` | `default-features = false`、`["sink", "std"]` |
| `tracing` | `0.1` | — |
| `tracing-subscriber` | `0.3` | `["env-filter"]` |

`[dev-dependencies]`：`tokio = { version = "1", features = ["full"] }`、`tempfile = "3"`。
仓库内提交了 `Cargo.lock`，锁定完整依赖图（本仓库不是 workspace，是独立包）。

**被宿主作为依赖使用。** NyaNyaBot 以 path 方式依赖本 crate，宿主 `crates/nyanyabot/Cargo.toml` 中为：

```toml
# Connect 协议的消息层与 Noise 加密层由客户端桥与宿主共用。
# 放在 Connect 仓库而不是本仓库，是为了让「协议定义」只有一个真源：
# 两侧各自复制一份迟早会漂移。
nyanyabot-connect = { path = "../../../NyaNyaBotConnect" }
```

正是这个相对路径决定了两个仓库必须并排放在同一个父目录下：从
`<父目录>/NyaNyaBot/crates/nyanyabot` 出发，`../../../NyaNyaBotConnect` 解析为
`<父目录>/NyaNyaBotConnect`。因此构建宿主需要本仓库作为宿主仓库的同级目录存在
（反过来，单独使用本 crate 不需要宿主在场）。

---

## 2. 架构与数据流

### 2.1 启动顺序

`src/main.rs`（`run()`）严格按以下顺序执行：

1. `Config::load(path)`：读取并反序列化 JSON 配置文件。
2. 建立**无界**事件 channel，按 `downstream.kind` 构造下游并 `spawn()` 其事件循环。此刻产生的事件
   先堆积在 channel 中，上游尚未连接也不会丢失。
3. `tokio_tungstenite::connect_async(upstream.url)` -> `WsByteStream` -> 以 initiator 身份执行
   `session::handshake(...)`。
4. `session::spawn_session(...)`：在 split 出来的流上各起一个读任务与写任务。
5. 发送携带当前 bot 列表的 `control/hello`。
6. 启动 **bot 巡检任务**：每 2 秒快照一次 `downstream.bot_ids()`，列表变化就重发 `control/hello`。
   之所以需要它，是因为 bot 识别（`get_login_info`）是连接建立后异步完成的，握手瞬间发出的第一个
   `hello` 可能早于任何 bot 被识别。
7. 启动可选的 Web 状态面板。
8. 事件转发循环：从 channel 取事件、补齐 `self_id`、以 `event` 发给上游。该循环结束时（上游写
   channel 已关闭）进程退出。

### 2.2 消息流

```text
下游事件  ->  EventSink 闭包  ->  mpsc channel  ->  event{self_id, event}  ->  上游
上游 call{id, action, params}  ->  tokio::spawn  ->  Downstream::call()  ->  reply{id, status, retcode, msg, data}
下游状态  ->  control/hello（启动时一次，bot 列表每次变化再发）
上游 control/ping  ->  control/pong
```

`Downstream::call` 刻意区分两类失败（`src/downstream/mod.rs`、`src/bridge.rs`）：

* `Err(..)` **只**表示传输层失败，桥接层转成 `reply{status:"failed", retcode:-1, msg:<错误文本>}`；
* 业务失败（未登录、参数错误、动作不支持）以
  `Ok({"status":"failed","retcode":<码>,...})` 原样透出，让宿主看到协议端自己的 retcode，
  而不是误判为需要重试的传输问题。

每条进入的 `call` 都在独立的 `tokio::spawn` 中执行，慢动作不会阻塞读循环（`src/session.rs`）。

### 2.3 线上帧格式

```text
WebSocket 二进制帧
  -> u32 大端长度前缀 + Noise 密文                     （上限 65535 字节）
       -> 明文 = UTF-8 JSON，一条 src/protocol.rs 中的 Message   （上限 65519 字节）
```

* 握手之前，initiator 先以**明文写出 8 字节 `key_id`**，双方据此查出
  `(对端静态公钥, PSK)`。
* 握手消息（`m1`、`m2`）各自带 `u32` 大端长度前缀（`src/session.rs`）。
* 使用 `WsByteStream` 适配层时，每一次 `AsyncWrite::write_all` 恰好对应一个 WebSocket 二进制帧，
  因此 key_id、长度前缀与载荷可能各自成帧到达。读侧是面向字节流并按长度前缀重组的，
  所以对端实现**不能**假设「一帧就是一条消息」。
* `src/wsstream.rs` 就是 `WebSocketStream` -> `AsyncRead + AsyncWrite` 的适配器；只有 `Binary` 与
  `Close` 帧有意义，其余帧被跳过。

### 2.4 消息层

定义在 `src/protocol.rs`，以 `kind` 字段作判别（snake_case）；每个变体都带 `v`
（`PROTOCOL_VERSION = 1`）：

| `kind` | 方向 | 字段 | 说明 |
|--------|------|------|------|
| `call` | 宿主 -> Connect | `id`、`self_id`、`action`、`params` | 一次 API 调用 |
| `reply` | Connect -> 宿主 | `id`、`status`、`retcode`、`msg`、`data` | `id` 原样回填 |
| `event` | Connect -> 宿主 | `self_id`、`event` | `event` 必须已是 OneBot v11 形状 |
| `control` | 双向 | `op`，可选 `id`/`bots`/`reason` | `op` 取值 `ping`/`pong`/`hello`/`rekey`/`bye` |
| `frag` | 双向 | `msg_id`、`seq`、`total`、`data` | `data` 是某一片明文的 base64 |

`event` 载荷必须包含的字段（由各下游实现负责补齐，见 `src/downstream/mod.rs`）：`post_type`、
`message_type`、`self_id`、`time`、`user_id`；消息事件还需 `group_id`、`message`、`raw_message`
（CQ 码）、`real_seq`。`raw_message` 是隐藏的硬依赖——缺了它，针对 `[CQ:at,...]` 的命令匹配永远不会
触发；`real_seq` 是去重键。

`control/hello` 携带 `BotDescriptor{self_id, protocol, nickname}`；`protocol` 是种类名
（`onebot`/`milky`/`satori`），`nickname` 目前恒为空串（`bridge::hello_from_downstream`）。

### 2.5 加密

`src/crypto.rs` 基于 `snow` 0.10 实现 `Noise_KKpsk0_25519_ChaChaPoly_BLAKE2s`（features 已裁剪到
Curve25519 + ChaCha20-Poly1305 + BLAKE2s + SHA2 + getrandom）：

* 1 RTT，双向认证，双方的静态公钥全程不上线；
* 32 字节静态私钥、32 字节对端静态公钥，以及**每个 Connect 与宿主配对独立的 32 字节 PSK**，
  PSK 混入第一条消息（`psk0`）；
* 选择 `KKpsk0` 而非 `XXpsk3` 是有意为之：`XXpsk3` 的 PSK 必须在 responder 构造前确定，宿主只能配
  一个全局共享 token；配合 `key_id` 前导的 `KKpsk0` 才能做到每对连接独立密钥；
* 自动密钥轮换是**计数器驱动**：每个方向每 `2^20` 条消息（`DEFAULT_REKEY_AFTER`）各自轮换一次，
  双方以消息序号为共同时间轴，因此无需带内协商，也没有竞态窗口。两端必须使用同一阈值
  （`Transport::set_rekey_after` 供测试使用；阈值不一致会导致解密失败，仓库中有对应的回归测试）；
* `spawn_session` 用 `Mutex` 包裹 `Transport`：Noise 要求每个方向的帧序严格一致，因此加解密只在单帧
  期间持锁；
* `src/crypto.rs` 与 `src/downstream/onebot.rs` 都写明了安全红线：**断链后绝不自动重放 `call`**。
  `send_group_msg` 超时的时候消息可能已经发出，重复发送比一次可见的失败更糟。

### 2.6 分片

由 `src/fragment.rs` 与 `Message::Frag` 实现。任何超过 `MAX_PLAINTEXT_FRAME`（65519 字节）的消息
——大 base64 图片、长文本、大的群成员列表——在写路径上切分，在读路径上重组：

* 每片明文 `FRAGMENT_CHUNK_SIZE` = 16 KiB，逐片 base64；
* 重组容忍乱序，重复分片幂等；
* 针对恶意对端的资源上限：未收齐消息最多 `MAX_PENDING_MESSAGES` = 16 条、缓冲明文总量最多
  `MAX_PENDING_BYTES` = 8 MiB、单条最长等待 `PENDING_TTL` = 60 秒。超限时按最旧先丢，并计入
  `Reassembler::dropped()` 供上层记日志；
* `seq >= total`、`total == 0`、同一 `msg_id` 的 `total` 不一致、非 base64 载荷都会被拒绝。

---

## 3. 支持的下游与协议矩阵

### 3.1 矩阵

`downstream.kind` 选择适配器（`main::build_downstream`）：

| `kind` | 传输形态 | 监听方 | 动作调用路径 | 事件路径 | 额外必填配置 |
|--------|----------|--------|--------------|----------|--------------|
| `onebot`（正向 WS） | OneBot v11 over WebSocket，Connect 出连 | 协议端 | 同一条 WS，`{"action","params","echo"}` | 同一条 WS | `downstream.url` |
| `onebot`（多形态） | 反向 WS 和/或 HTTP API 和/或 HTTP Webhook | Connect（反向 WS、Webhook）/ 协议端（HTTP API） | 优先 `http_api_base`，否则用反向 WS 加 `echo` | 反向 WS 和/或 `POST /` Webhook | `reverse_ws_listen`、`http_api_base`、`http_webhook_listen` 至少一项 |
| `milky` | Milky：WS 收事件，HTTP 调 API | 协议端 | `POST {endpoint}/api/{action}` | `ws://{host}:{port}/event` | `downstream.endpoint` |
| `satori` | Satori：WS 收事件，HTTP 调 API | 协议端 | `POST {endpoint}/v1/{action}`，带 `Satori-Platform`、`Satori-User-ID` | `ws://{host}:{port}/v1/events`，并先发 `{"op":3}` | `downstream.endpoint` 与 `downstream.platform` |

`kind = "onebot"` 时，只要三项多形态字段中**任意一项**非空就切换到多形态实现，此时 `downstream.url`
被忽略（`src/main.rs`）。

由 Connect 主动出连的三条 WebSocket 链路 —— OneBot 正向 WS、Milky 事件 WS、Satori 事件 WS ——
断线重连一律是指数退避 `1 秒 -> 60 秒` 封顶、每次翻倍，并叠加 ±20 % 抖动（`shared::jitter`），
以避免多个 Connect 同时重连把协议端打出尖峰。HTTP 请求路径（Milky、Satori、OneBot HTTP API）
一次调用一个请求、同样 30 秒超时、且不重试。动作调用超时统一为 30 秒（`CALL_TIMEOUT` / `HTTP_TIMEOUT`）。

### 3.2 OneBot 正向 WebSocket（`src/downstream/onebot.rs`）

* 连接 `downstream.url`（`ws://...`）；`access_token` 非空时追加
  `Authorization: Bearer <access_token>` 请求头。
* 请求-响应靠 OneBot v11 的 `echo` 字段配对：带 `echo` 且**没有** `post_type` 的帧是响应，带
  `post_type` 的是事件。
* 连接建立后立即发起 `get_login_info`（3 秒预算，尽力而为）取 `self_id`，随后 `get_version_info`
  识别协议端实现。
* 断线时清空出站通道，**在途请求全部丢弃，不排队、不重放**。
* 只有一个 `self_id` 槽位：同一端点上的第二个账号会覆盖前一个。
* WebSocket 客户端编译时未启用 TLS feature，因此不支持 `wss://`（见 `Cargo.toml`：
  "仅 ws://，wss 由反代终止"）。

### 3.3 OneBot 多形态（`src/downstream/onebot_multi.rs`）

OneBot v11 四种形态与方向：

| 形态 | 监听方 | 承载内容 |
|------|--------|----------|
| 正向 WS | 协议端 | 事件 + 调用（由 `onebot.rs` 实现，`OneBotMulti` 不含此形态）|
| 反向 WS | **Connect** | 事件 + 调用 |
| HTTP API | 协议端 | 仅调用 |
| HTTP Webhook | **Connect** | 仅事件 |

* `reverse_ws_listen` 是 `SocketAddr`（如 `0.0.0.0:6700`），由 axum 提供服务；升级端点为 `/` 与
  `/onebot/v11/ws`。入站帧的分类方式与正向 WS 完全一致。升级请求**不做鉴权**
  （见[第 9 节](#9-已知限制)）。
* `http_api_base` 必须以 `http://` 开头；请求为 `POST {base}/{action}`，`access_token` 非空时带
  `Authorization: Bearer <access_token>`。出站调用优先走这条路径，因为它无状态、最稳。
* `http_webhook_listen` 是 `SocketAddr`；端点为 `POST /`，当 `access_token` 非空时校验
  `Authorization: Bearer <token>` 或 `?access_token=<token>`（`shared::check_inbound_token`，恒定时间
  比较）。应答：`204` 已接收、`401` token 不对、`400` JSON 无法解析。
* 反向 WS 的会话登记带连接号，保证旧连接退出时不会把新连接的登记清掉
  （回归测试 `old_connection_exit_does_not_clobber_new_session`）。
* 提供者识别是**惰性**的：第一次 `call()` 触发一次 `get_version_info`，之后按能力表拦截后续调用。
* 若除空配置外什么都没给，`spawn()` 会返回
  `onebot: 至少需要一种形态（reverse_ws / http_api / http_webhook）`。

### 3.4 Milky（`src/downstream/milky.rs`）

Milky 与 OneBot 有三点关键差异，代码中已显式编码：

1. 它的 WebSocket 只收事件，所有 API 调用必须走 `POST {endpoint}/api/{action}`；
2. 业务失败仍返回 HTTP 200，必须看 `retcode`；
3. 响应带与 action 相关的外层包裹（如 `{"group": {...}}`），原样透传。

HTTP 客户端是手写的极简 HTTP/1.1 `POST`，直接跑在 `tokio::net::TcpStream` 上（不引入 hyper），带
`Connection: close`，因此只支持明文 `http://`；`https://` 会在调用路径上报
`milky: only plain http:// endpoint is supported (TLS via reverse proxy)`。非 200 状态归一化为
`{"status":"failed","retcode":-<status>,...}`。事件地址由 endpoint 派生：
`http://127.0.0.1:3010` -> `ws://127.0.0.1:3010/event`。`self_id` 取自入站事件的 `self_id` 字段。

### 3.5 Satori（`src/downstream/satori.rs`、`src/satori_translate/`）

两条硬性要求，不满足就完全连不上 LLBot 类 Satori 端点：

1. 每个 HTTP 请求必须同时带 `Satori-Platform` 与 `Satori-User-ID`（机器人账号）两个头；
2. WebSocket 握手完成后必须先发鉴权包 `{"op":3}`，否则收不到任何事件。

具体行为：

* HTTP：`POST {endpoint}/v1/{action}`，仅支持明文 `http://`，失败归一化规则与 Milky 相同；
* WS：派生出 `ws://{host}:{port}/v1/events`；只处理 `op == 0` 且带 `body` 的帧；
* 入站事件先经 `satori_translate::translate_event` 翻译成 OneBot v11 形状再上报上游；未识别的 Satori
  类型保留为 `meta_event` 并附带 `_native` 原始载荷，而不是丢弃；
* `downstream.user_id` 会立即播种 bot 列表（非 0 时 `bot_ids()` 返回它），因此首个事件到来之前
  `hello` 就是有内容的；
* `Satori-Platform` 是自由字符串，通常填实现名（如 `LLBot`）。

翻译层严格对齐 Satori 的**线上行为**而非类型声明（`src/satori_translate/mod.rs`）：
`@satorijs/core` 在 dispatch 前会改写 `session.type`，所以线上值是 `message-created`，`message` 永不
出现；此外还会发出 `@satorijs/protocol` 未声明的类型（`login-added`、`channel-removed`、
`message-update`、`interaction/button` 等）。实现按别名成对接受，未知类型一律保留。

Satori 的 ID 是字符串，OneBot 的 ID 是 `i64`。纯数字 ID 原样解析；非数字 ID 用稳定的 63 位 FNV-1a
哈希折叠，同时额外输出 `message_id_str` / `channel_id_str` 保留原值。

消息内容使用 XHTML 风格的 Satori 元素字符串语法（`src/satori_translate/element.rs`，与
`@satorijs/element@3.2.0` 对齐）：属性值一律是字符串，`text` 元素序列化为转义后的纯文本，无子节点时
输出自闭合形式。段与元素的映射及降级规则见 `segment_to_element` / `push_segments`：
`forward`/`node` 段被丢弃（Satori 没有合并转发概念），`face`、`json`、`xml`、`markdown`、`mface`、
`dice`、`rps`、`shake`、`poke` 降级为文本并记警告日志。

动作翻译（`translate_action`）覆盖 `send_msg`、`send_group_msg`、`send_private_msg`、
`send_group_forward_msg`/`send_forward_msg`（降级为普通消息）、`get_msg`、`delete_msg`、
`get_group_info`、`get_group_list`、`get_group_member_info`、`get_group_member_list`、
`get_stranger_info`、`get_login_info`、`get_friend_list`、`delete_friend`、`set_msg_emoji_like`；
对 `set_group_card`、`set_group_ban` 以及任何未映射动作返回错误。
**注意**：`SatoriDownstream::call` 是把 OneBot 动作名直接 POST 到 `/v1/{action}` 的，见
[第 9 节](#9-已知限制)。

### 3.6 提供者识别与能力门控（`src/downstream/provider.rs`）

`detect_provider()` 对上报名做大小写不敏感的**包含**匹配：

| 匹配关键词 | `ImProvider` | 说明 |
|------------|--------------|------|
| `napcat` | `NapCat` | OneBot v11，四种传输形态 |
| `llbot`、`lucky`、`llonebot` | `LuckyLillia` | OneBot 11 + Milky + Satori，带有源自 LLOneBot 的大量扩展动作 |
| `snowluma`、`snow` | `SnowLuma` | TypeScript 互操作运行时 |
| `pico` | `PicoOnebot` | Android 原生，极轻量 |
| `lagrange` | `Lagrange` | 走 Milky 协议而非 OneBot 11 |
| 其它 / 空 | `Unknown(name)` | 绝不因未识别而拒绝连接：OneBot 是开放标准 |

`provider_from_version_info()` 依次尝试 `app_name`、`impl_name`、`implementation`、`name` 字段，先看
顶层，再看 `data` 里面。

`ProviderQuirks::supports(action)` 在**发出任何网络请求之前本地拦截**，被拦截的动作返回
`{"status":"failed","retcode":1404,"msg":"action '<a>' is not supported by <provider>"}`：

* `PicoOnebot`：群管理类（`set_group_ban`、`set_group_whole_ban`、`set_group_admin`、
  `set_group_card`、`set_group_special_title`、`set_group_kick`、`del_group_ban`）与戳一戳类
  （`group_poke`、`friend_poke`、`poke`、`send_poke`）被拦截；
* `Lagrange`：`events_stable = false`，启动时会记一条警告
  （"该提供者部分事件类型仍在实现中，事件流可能不完整"）；
* 其余平台（含 `Unknown`）一律按全能力假设——设计取向是宁可让协议端自己拒绝，也不在本地错杀一个
  实际可用的动作。

`src/downstream/private_api.rs` 再加一层：私有（非标准）动作的归属表。在当前版本中它收录了 **65** 个
OneBot v11 标准动作（含 go-cqhttp 已成事实标准的扩展）与 **155** 个私有动作条目，其中 98 个为 NapCat
独有、23 个为 LuckyLillia 独有、34 个由两家共有。`lookup()` 返回 `Standard` / `PrivateSupported` /
`PrivateUnsupported` / `Unknown`，只有 `PrivateUnsupported` 会拦截。表里没有的动作一律放行。
`PicoOnebot` 不声明任何私有动作；`SnowLuma` 的接口清单不可达，因此完全没有收录它的私有动作。

需要强调：上述门控**只作用于 OneBot 下游**。`MilkyDownstream` 与 `SatoriDownstream` 不做探测，也不查
表（其 `provider()` 停留在 trait 默认值）。

---

## 4. 快速开始

### 4.1 构建

```bash
git clone https://github.com/xiaocaoooo/NyaNyaBotConnect.git
cd NyaNyaBotConnect
cargo build --release
# 产物：target/release/nyanyabot-connect
```

前置条件：支持 Edition 2024 的 Rust 工具链（本仓库在 `rustc 1.100.1` 上验证过），以及可用的网络或
完整的 cargo 缓存，用于拉取 `Cargo.toml` 列出的依赖（tokio、serde、snow、base64、anyhow、
async-trait、带 `ws` feature 的 axum、tokio-tungstenite、futures-util、tracing、tracing-subscriber）。

### 4.2 生成密钥对（首次配对）

```bash
./target/release/nyanyabot-connect keygen
```

输出形如：

```text
# NyaNyaBotConnect 静态密钥对（Curve25519）
# private_key 写入本机配置；public_key 交给 NyaNyaBot 侧登记。
private_key = "<base64，32 字节>"
public_key  = "<base64，32 字节>"

# 两侧配置需填入同一个 key_id 与 psk。
```

把 `private_key` 写入本机配置，把 `public_key` 交给宿主侧登记，并确保两侧使用**相同**的 `key_id` 与
**相同**的 `psk`。

### 4.3 编写配置

最小的 OneBot 正向 WS 配置：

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

### 4.4 运行

```bash
RUST_LOG=info ./target/release/nyanyabot-connect run ./config.json
```

启动成功的标志是依次出现 `nyanyabot-connect starting`、`上游握手完成`、`桥接就绪`；随后进程停留在
事件转发循环中。

---

## 5. 配置参考

配置文件是一份 JSON 文档，其路径是配置进程的唯一途径：没有任何命令行覆盖项；除 `RUST_LOG` 之外，
**不读取任何环境变量**（见 `src/config.rs` 的 `Config::load`）。

### 5.1 顶层

| 键 | 是否必填 | 默认值 | 含义 |
|----|----------|--------|------|
| `upstream` | 是 | 无 | 宿主连接参数 |
| `downstream` | 是 | 无 | IM 协议端参数 |
| `webui` | 否 | 缺省即不启用 | 状态面板 |

缺少 `upstream`、`downstream` 或 `downstream.kind` 会导致反序列化失败并报
`invalid config '<路径>'`。

### 5.2 `upstream.*`

| 字段 | 默认值 | 合法取值 | 校验位置 |
|------|--------|----------|----------|
| `url` | 无（必填） | 宿主 Connect 端点的 WebSocket 地址，例如 `ws://127.0.0.1:9443/connect`。本 crate 不校验其格式，直接交给 `connect_async`。编译时未启用 TLS，故 `wss://` 不可用 | `main.rs` |
| `key_id` | 无（必填） | 恰好 16 个十六进制字符，解析为 8 字节。首尾空白会被裁剪，允许大写。两侧必须一致；它在握手前以**明文**传输，不是机密 | `Config::key_id_bytes`（`config.rs`）|
| `private_key` | 无（必填） | 32 字节的 base64，本侧 Noise 静态私钥 | `b64()` 后由 `crypto::check_len` |
| `remote_public_key` | 无（必填） | 32 字节的 base64，**宿主**的 Noise 静态公钥 | 同上 |
| `psk` | 无（必填） | 32 字节的 base64，本配对的预共享密钥 | 同上 |

base64 使用标准字母表。长度不符或非法字符会给出点名字段的错误，例如
`psk is not valid base64`、`psk must be 32 bytes, got N`。

### 5.3 `downstream.*`

除 `kind` 外，下列字段都是可选的，默认为空串（或 `0`）；哪些字段起作用取决于 `kind`。

| 字段 | 默认值 | 适用 | 含义 |
|------|--------|------|------|
| `kind` | 无（必填）| 全部 | 取值 `onebot` \| `milky` \| `satori`。其它取值直接启动失败：`未知 downstream.kind：<x>（支持 onebot / milky / satori）` |
| `url` | `""` | `onebot` 正向 | 协议端的 `ws://` 地址。未配置任何多形态字段时必填，否则启动失败并报 `downstream.kind=onebot 需要配置 url`；一旦配置了多形态字段则被忽略 |
| `endpoint` | `""` | `milky`、`satori` | HTTP 根地址，如 `http://127.0.0.1:3010`。这两种 kind 下必填。事件 WS 地址由它派生 |
| `platform` | `""` | `satori` | `Satori-Platform` 请求头的值，通常是实现名。`satori` 下必填 |
| `user_id` | `0` | `satori` | `Satori-User-ID` 头的值（机器人账号）。非 0 时同时播种 `bot_ids()`，使首个事件之前 `hello` 就有内容 |
| `access_token` | `""` | 全部 | 作为 `Authorization: Bearer <token>` 发往：OneBot 正向 WS 握手、OneBot HTTP API、Milky 的 WS 与 HTTP、Satori 的 WS 与 HTTP。**入站**方向只在 HTTP Webhook 上校验。空串表示不做鉴权 |
| `reverse_ws_listen` | `""` | `onebot` 多形态 | 反向 WS 的监听 `SocketAddr`（如 `0.0.0.0:6700`），不是 URL |
| `http_api_base` | `""` | `onebot` 多形态 | 协议端 HTTP API 根地址，仅支持 `http://`（如 `http://127.0.0.1:5700`）。出站优先路径 |
| `http_webhook_listen` | `""` | `onebot` 多形态 | 接收推送事件的 `SocketAddr`，端点为 `POST /`（如 `0.0.0.0:5701`）|

### 5.4 `webui.*`

| 字段 | 默认值 | 含义 |
|------|--------|------|
| `listen_addr` | `""`（面板不启用）| 只读状态面板的监听 `SocketAddr`，如 `127.0.0.1:9099`。无法解析为 `SocketAddr` 时记日志 `webui 启动失败`，桥接本体继续运行 |

### 5.5 各下游类型的配置示例

OneBot，三种形态同时启用（协议端提供 HTTP API 时推荐）：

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

Milky（Lagrange `V2` 风格）：

```json
{ "downstream": { "kind": "milky", "endpoint": "http://127.0.0.1:3010", "access_token": "" } }
```

Satori（LLBot 风格）：

```json
{
  "downstream": {
    "kind": "satori", "endpoint": "http://127.0.0.1:5600",
    "platform": "LLBot", "user_id": 100012345, "access_token": ""
  }
}
```

（任何情况下 `upstream` 段都是必填，上面为了可读性做了省略。）

---

## 6. 运行与日志

### 6.1 命令行

```text
nyanyabot-connect keygen              生成静态 Curve25519 密钥对（首次配对）
nyanyabot-connect run <config.json>   启动桥接
nyanyabot-connect help | --help | -h  打印用法与最小配置示例
```

不带参数等价于 `help`。未知子命令会先打印 `未知命令：<x>` 再打印用法，并以状态码 `2` 退出。
`run` 缺少路径时报 `用法：nyanyabot-connect run <config.json>`。

### 6.2 日志输出

日志由 `tracing_subscriber::fmt()` 输出，过滤规则来自 `RUST_LOG`（`EnvFilter`）；变量未设置或非法时
默认 `info`。日志文案中英文混排，且部分字符串被测试断言所依赖，因此请按人类可读文本对待，不要当作
可解析接口。

常看的日志行：

| 级别 | 文案 | 含义 |
|------|------|------|
| info | `nyanyabot-connect starting`（字段 `upstream`、`downstream`）| 配置已加载，开始启动 |
| info | `onebot downstream: connected` / `milky downstream: ws connected` / `satori downstream: ws connected and identified` | 下游链路已连通 |
| info | `onebot downstream: bot identified`（字段 `self_id`）| `get_login_info` 成功 |
| info | `onebot downstream: provider identified`（字段 `provider`）| 提供者识别结果 |
| warn | `onebot downstream: provider stability note` | 该提供者的事件流被标记为不完整 |
| info | `上游握手完成` | Noise 握手完成 |
| info | `bot watcher: 列表变化，重发 control/hello` | bot 列表变化，重发 `hello` |
| info | `webui 已启动`（字段 `addr`）| 状态面板开始监听 |
| info | `桥接就绪` | 进入事件转发循环 |
| debug | `onebot downstream: reconnecting`（字段 `secs`）| 退避后即将重连 |
| warn | `上游已断开` / `事件通道结束，进程退出` | 上游写路径失败，进程即将退出 |

`RUST_LOG=nyanyabot_connect=debug` 可看到重连调度；`RUST_LOG=debug` 是集成测试使用的级别。

### 6.3 重连范围

| 链路 | 是否重连 | 策略 |
|------|----------|------|
| 上游（到 NyaNyaBot） | **不重连** | `emit_event` 失败即跳出转发循环，`run()` 返回 `Ok(())`，进程**以状态码 0 退出**。重启由外部守护负责 |
| OneBot 正向 WS | 重连 | 1 秒 -> 60 秒翻倍，±20 % 抖动 |
| OneBot 反向 WS / Webhook | 监听套接字 | bind 失败记 `bind failed`，该监听器就此停止，进程继续运行 |
| Milky 事件 WS | 重连 | 1 秒 -> 60 秒翻倍，±20 % 抖动 |
| Satori 事件 WS | 重连 | 1 秒 -> 60 秒翻倍，±20 % 抖动 |
| Milky / Satori / OneBot HTTP API | 不适用 | 一次调用一个请求，30 秒超时，按设计不重试（不重放 call）|

由于上游断链会导致进程退出，必须把 Connect 放在守护进程下运行（例如 systemd 的 `Restart=always`），
并预期每次重启都会重新完成一次 Noise 握手和一次 `control/hello`。

### 6.4 状态面板

由非空的 `webui.listen_addr` 启用。面板**刻意做成只读**：Connect 部署在边缘、紧贴 IM 协议端，在它
上面暴露可写接口只会额外增加攻击面；配置改动走文件加重启，更安全也更可审计。

| 路由 | 内容 |
|------|------|
| `GET /` | HTML 卡片：上游地址与连接状态、下游种类、bot 列表、运行时长与已转发事件计数、脱敏后的配置摘要 |
| `GET /api/status` | JSON：`upstream.{url,connected}`、`downstream.{kind,bots}`、`stats.{uptime_secs,events_forwarded,calls_handled}`、`config` |

配置摘要在 `main.rs` 中只由四个键构造：`upstream_url`、`downstream_kind`、`downstream_url`、
`downstream_endpoint`。`private_key`、`remote_public_key`、`psk`、`access_token` 刻意不会交给面板。
所有插值内容都做了 HTML 转义。

---

## 7. 测试

```bash
cargo test            # 当前版本共 169 个测试
cargo test --lib      # 仅单元测试
cargo test --test dual_process_e2e
```

在 commit `6700915` 上的构成：模块内单元测试 166 个，`tests/dual_process_e2e.rs` 集成测试 3 个。
`tests/dual_process_e2e.rs` 是 `tests/` 下唯一的文件。

| 测试目标 | 数量 | 说明 |
|----------|------|------|
| `cargo test --lib` | 166 | `src/` 下 20 个文件中有 17 个含 `#[cfg(test)] mod tests` |
| `cargo test --bin nyanyabot-connect` | 0 | 当前版本 `src/main.rs` 没有单元测试 |
| `cargo test --test dual_process_e2e` | 3 | 唯一的集成测试文件 |
| 文档测试 | 0 | 没有任何文档示例被编译为测试 |

按文件统计的单元测试数：

| 文件 | 数量 | 文件 | 数量 |
|------|------|------|------|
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
| | | **单元小计** | **166** |

`src/config.rs` 的测试借助 `tempfile`（除 `tokio` 之外唯一的 dev-dependency）对真实文件执行
`Config::load`。

值得关注的覆盖面（而非平铺清单）：

* **加密** —— 完整 KKpsk0 握手、双向收发、重放拒绝、PSK 不一致、计数器驱动轮换跨多个轮换点仍保持
  同步、阈值不一致时**必定**解密失败、超长明文拒绝、密钥长度校验、握手未完成时拒绝
  `into_transport()`。
* **分片** —— 200 KB 消息往返、乱序与重复分片、`seq`/`total` 校验、未收齐条数与字节数上限、多条消息
  交错。
* **桥接** —— 业务失败带原 retcode 透出、传输错误映射为 `retcode: -1`、`hello` 由下游 bot 列表构造、
  `msg` 与 `message` 键的别名兼容。
* **OneBot 多形态** —— 在 127.0.0.1 随机端口上开真实套接字：反向 WS 往返（事件进、调用出）、
  Webhook 鉴权（先 `401` 再 `204`，并确认真的送达）、惰性提供者识别后本地 `1404` 拦截且可证明未向
  协议端发包、以及「旧连接退出不会清掉新连接」的回归测试。
* **提供者 / 私有 API 表** —— 名称变体识别、嵌套 `data` 形状、各平台 quirks、
  「任何平台都不得拦截基础收发与查询动作」、表规模守卫、不遮蔽与不重复等不变量。
* **Satori 翻译** —— 事件归类（含别名形式）、直连频道映射为 `private`、撤回/表情回应/成员变动/登录
  类映射、未知类型保留为 `meta_event`、动作翻译、合并转发降级、段与元素往返、CQ 码合成与再解析、
  ID 哈希稳定性。

`tests/dual_process_e2e.rs` 是唯一启动**真实二进制**的测试（以子进程方式执行
`env!("CARGO_BIN_EXE_nyanyabot-connect")`），因此它覆盖了同进程测试无法覆盖的部分：CLI 参数处理、
真实 `config.json` 反序列化、进程启动与生命周期、退出码与 stderr。它验证三件事：

1. `connect_binary_starts_and_handshakes` —— 进程内的宿主桩在真实 TCP 端口监听，完成 WebSocket 升级，
   读出 8 字节 `key_id`，以 **responder** 身份完成 KKpsk0 握手，并断言第一条解密出来的消息必须是
   `control/hello`。生成的配置里下游故意指向 `ws://127.0.0.1:1`：即便下游循环一直重试失败，进程也
   必须能完成上游握手。
2. `invalid_config_exits_nonzero` —— `key_id: "abcd"` 必须导致非 0 退出码，且 stderr 中包含 `key_id`
   或 `Error`。
3. `help_subcommand_succeeds` —— `help` 以 0 退出并打印 `nyanyabot-connect`。

用宿主桩是有意选择：真实宿主二进制需要完整配置、插件乃至数据库，而这条链路里宿主只需要 Noise
responder 与帧收发。因此该测试的定位是「Connect 侧真进程 + 同协议宿主桩」。

由于部分测试会绑定本机端口，测试环境必须允许监听套接字。

---

## 8. 项目结构

```text
Cargo.toml                      包与依赖清单（edition 2024，publish = false）
Cargo.lock                      锁定的依赖图
README.md / README_zh.md        本文档（英文 / 中文，结构一一对应）
src/
  main.rs                       CLI（keygen/run/help）、启动顺序、下游工厂、bot 巡检、事件转发循环
  lib.rs                        模块树、对外共用导出、LinkError、UNSUPPORTED_ACTION_RETCODE
  config.rs                     UpstreamConfig / DownstreamConfig / WebUiConfig，key_id 与 base64 解析
  protocol.rs                   消息层：call/reply/event/control/frag，版本与尺寸常量
  crypto.rs                     Noise KKpsk0 握手、Transport seal/open、计数器驱动 rekey、密钥生成
  session.rs                    initiator 握手、读写循环、ping->pong、call 分发
  wsstream.rs                   WebSocketStream -> AsyncRead + AsyncWrite 适配器
  fragment.rs                   分片与带内存/时间上限的 Reassembler
  bridge.rs                     事件包装、call -> reply 映射、hello 构造
  shared.rs                     escape_cq、constant_time_eq、check_inbound_token、jitter、next_request_id
  webui.rs                      只读状态面板（axum）
  downstream/
    mod.rs                      Downstream trait、EventSink、DownstreamKind
    onebot.rs                   OneBot v11 正向 WebSocket 客户端
    onebot_multi.rs             OneBot v11 反向 WS 服务端 + HTTP API 客户端 + HTTP Webhook 服务端
    milky.rs                    Milky：WS 事件 + 手写 HTTP/1.1 API 客户端
    satori.rs                   Satori：WS 事件（op 3 鉴权包）+ HTTP API 客户端
    provider.rs                 ImProvider 识别 + ProviderQuirks 能力门控
    private_api.rs              标准动作清单与私有动作归属表
    satori_translate.rs         早期版本的 Satori -> OneBot 翻译；没有任何 `mod` 声明引用它，
                                因此不参与编译（实际使用的是 src/satori_translate/）
  satori_translate/
    mod.rs                      Satori -> OneBot 事件翻译、OneBot -> Satori 动作翻译、
                                CQ 码与元素互转、ID 折叠
    element.rs                  Satori 元素模型（XHTML 风格字符串语法）编解码
tests/
  dual_process_e2e.rs           真实进程对同协议宿主桩的端到端验证
```

本仓库中**没有** `build.rs`，没有代码生成，没有 `config.json` 样例文件，没有 `.env` 处理，也**没有**
`Dockerfile` / `docker-compose.yml` / CI 配置。

---

## 9. 已知限制

以下每一条都是从 commit `6700915` 的代码中直接读出的结论，不是依据命名推测。

1. **上游不重连。** 宿主链路断开后转发循环跳出，进程以状态码 `0` 退出。必须交给守护进程
   （systemd `Restart=always`、docker `restart: unless-stopped`）。`src/lib.rs` 里存在 `LinkError` 及其
   `is_retryable()`，但没有任何重连路径使用它们。
2. **全链路无 TLS。** 上游 WebSocket 客户端与 OneBot 正向 WS 编译时未启用 TLS feature，`wss://` 不可
   用；Milky、Satori、OneBot HTTP API 的手写 HTTP 客户端只接受 `http://`，遇到 `https://` 会失败。
   另需注意：Milky/Satori 的 WS 地址派生在遇到 `https://` 前缀时会剥掉它但仍生成明文 `ws://`。
   TLS 请交给反向代理终止。
3. **Satori 的出站动作没有翻译。** `SatoriDownstream::call` 把 OneBot 动作名与 OneBot 参数原样 POST 到
   `POST /v1/{action}`；`translate_action()` 虽然由库导出，但并未在该路径上被调用。入站的 Satori 事件
   是会翻译的。
4. **每个进程、每个下游只支持一个 bot 账号。** `OneBotDownstream`、`OneBotMulti`、`MilkyDownstream`、
   `SatoriDownstream` 都只保存单个 `self_id`。多账号请运行多个 Connect 进程。
5. **只处理 `control/ping`。** Connect 会用 `pong` 应答 `ping`，但自己从不主动发 `ping`；
   `control/rekey` 与 `control/bye` 在消息层有定义，但本二进制既不发送也不处理
   （`Transport::rekey()` 的注释说明它只适用于空闲且两端协调好的链路，生产环境用计数器驱动轮换）。
6. **协议版本不做协商。** 每条消息都带 `v`，但接收侧不做任何校验，因此不可能产生
   `VERSION_MISMATCH`。
7. **`hello` 的 bot 描述没有昵称**（`nickname` 恒为 `""`），宿主无法据此展示名称。
8. **能力门控只覆盖 OneBot。** Milky 与 Satori 不做探测；而且尽管 `src/downstream/mod.rs` 的注释提到
   Milky 应调用 `get_impl_info`，代码中没有任何路径调用它。
9. **入站事件走无界 channel。** 宿主变慢或卡死时缓冲会持续增长，直到进程被重启；两个方向都没有反压
   信号（`LinkError::Backpressure` 未被使用）。
10. **状态面板的计数只接了一半。** `events_forwarded` 在转发循环里累加；`calls_handled` 出现在 JSON 与
    HTML 中但没有任何自增点；`upstream_connected` 在握手后被置位且不再清零，因此它的含义是
    「握手曾完成过」，不是「链路当前仍然连通」。
11. **反向 WebSocket 端点不鉴权。** `access_token` 在 HTTP Webhook 上校验（请求头或查询参数），也在所有
    出站请求上携带，但反向 WS 的升级处理函数没有检查它。该端口必须绑定在可信网络内。
12. **手写 HTTP 客户端极简。** `Connection: close`、一连接一请求、在 `\r\n\r\n` 之后直接把剩余字节当
    JSON 解析：不支持分块传输编码（chunked）、重定向与 keep-alive。
13. **没有打包产物。** 没有 `Dockerfile`、没有发布镜像、没有 CI、没有 `LICENSE` 文件
    （仅 `Cargo.toml` 中声明 `license = "MIT"`），且 `publish = false`，因此 crates.io 上没有本 crate。
    请从源码构建：`cargo build --release`。
14. **日志文案不稳定。** 中英文混排，虽被测试引用，但不构成对外接口。

---

## 10. 相关仓库

| 仓库 | 相对 Connect 的角色 |
|------|---------------------|
| [xiaocaoooo/NyaNyaBot](https://github.com/xiaocaoooo/NyaNyaBot) | 宿主：在加密链路另一端接收归一化后的 OneBot 形状事件，分发给插件，并提供 WebUI。即 `upstream.url` 指向的对端 |
| [xiaocaoooo/nyanyabot-proto](https://github.com/xiaocaoooo/nyanyabot-proto) | NyaNyaBot 的共享 gRPC 协议（`nyanyabot.plugin.v1`）与插件运行时。本 crate **不使用**它 —— Connect 的线上协议在 `src/protocol.rs` 本地定义 |
| [xiaocaoooo/NyaNyaBotConnect](https://github.com/xiaocaoooo/NyaNyaBotConnect) | 本仓库 |
