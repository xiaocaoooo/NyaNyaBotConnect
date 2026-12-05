//! 下游（IM 协议端）抽象。
//!
//! # 方向
//!
//! ```text
//! IM 协议端（NapCat / Milky / Satori）
//!       ↕  ← 本模块（下游）
//! NyaNyaBotConnect
//!       ↕  ← 加密管道（crate::protocol + crate::crypto）
//!    NyaNyaBot
//! ```
//!
//! # 为什么需要这层
//!
//! 三种下游协议的连接形态差别很大（OneBot 能 WS 双向；Milky 的 WS 只能收事件、
//! API 必须走 HTTP；Satori 需要额外的鉴权头与 `{"op":3}` 包）。抽象出
//! [`Downstream`] 之后，[`crate::bridge`] 只关心「拿到 OneBot 形状的事件」
//! 与「把 action 送出去」，不必为每种协议写一遍桥接逻辑。
//!
//! # 事件必须归一化成 OneBot 形状
//!
//! 这是整套设计的核心约定（见 `.agents/docs/responsibility-boundary.md` §4）：
//! 上游 NyaNyaBot **只认 OneBot v11 形状的事件**。所以各下游实现必须在
//! 自己内部完成翻译，且必须补齐下游依赖的关键字段：
//!
//! - `post_type` / `message_type` / `self_id` / `time` / `user_id`
//! - 消息事件还需 `group_id`、`message`、**`raw_message`（CQ 码）**、`real_seq`
//!
//! `raw_message` 是隐藏的硬依赖：`query` 插件的命令正则匹配 `[CQ:at,...]`，
//! 缺少它命令就永远不触发。`real_seq` 是去重键。

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

/// 一条从下游拿到的事件（已是 OneBot v11 形状）。
pub type EventSink = Arc<dyn Fn(Value) + Send + Sync>;

/// 下游协议种类。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownstreamKind {
    OneBot,
    Milky,
    Satori,
}

impl DownstreamKind {
    pub fn as_str(self) -> &'static str {
        match self {
            DownstreamKind::OneBot => "onebot",
            DownstreamKind::Milky => "milky",
            DownstreamKind::Satori => "satori",
        }
    }
}

/// 一种下游协议端。
#[async_trait]
pub trait Downstream: Send + Sync {
    fn kind(&self) -> DownstreamKind;

    /// 已识别的 IM 提供者。
    ///
    /// 连接建立后由各实现自行探测（OneBot 调 `get_version_info`，
    /// Milky 调 `get_impl_info`）。未探测前返回 Unknown。
    fn provider(&self) -> ImProvider {
        ImProvider::Unknown("(未探测)".into())
    }

    /// 已登录的 bot 列表。用于向上游 `control/hello` 汇报。
    fn bot_ids(&self) -> Vec<i64>;

    /// 发起一次 action。
    ///
    /// `Err` 仅表示**传输层**失败；协议端的业务错误应表达为
    /// `{"status":"failed","retcode":..}` 的 `Ok(Value)`，与上游约定一致。
    async fn call(&self, self_id: i64, action: &str, params: Value) -> Result<Value>;
}

pub mod milky;
pub mod onebot;
pub mod private_api;
pub mod provider;
pub mod onebot_multi;
pub mod satori;
pub mod satori_translate;

pub use milky::MilkyDownstream;
pub use onebot::OneBotDownstream;
pub use provider::{ImProvider, ProviderQuirks, detect_provider, provider_from_version_info};
pub use onebot_multi::{OneBotMulti, OneBotMultiConfig};
pub use satori::SatoriDownstream;