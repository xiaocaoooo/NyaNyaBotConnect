//! NyaNyaBotConnect：NyaNyaBot 的客户端侧协议桥。
//!
//! # 定位
//!
//! 见 `.agents/docs/responsibility-boundary.md`：
//!
//! ```text
//! IM 协议端 (NapCat / Milky / Satori)
//!       ↕  OneBot / Milky / Satori（Connect 扮演各自的对应角色）
//! NyaNyaBotConnect  ── 翻译成 OneBot 形状 + Noise 加密 + 心跳重连
//!       ↕  自定义协议（Noise_KKpsk0）
//!    NyaNyaBot     ── connect 适配器（纯管道）+ 分发 + 插件 + WebUI
//! ```
//!
//! # 模块
//!
//! - [`protocol`]：消息层结构（`call` / `reply` / `event` / `control` / `frag`）
//! - [`crypto`]：Noise 握手、加解密、rekey、密钥生成
//!
//! # 尚未实现
//!
//! - 与 NyaNyaBot 的 WebSocket 传输（含 key_id 前导与分帧）
//! - 朝 IM 侧的 OneBot / Milky / Satori 服务端与客户端
//! - 事件翻译（复用 NyaNyaBot 三个适配器的实现作为参考）
//! - 心跳、重连、会话状态机

pub mod bridge;
pub mod config;
pub mod crypto;
pub mod downstream;
pub mod fragment;
pub mod protocol;
pub mod session;
pub mod satori_translate;
pub mod shared;
pub mod webui;
pub mod wsstream;

pub use crypto::{Handshake, Transport};
pub use protocol::{BotDescriptor, ControlOp, Message, PROTOCOL_VERSION};

// ---------------------------------------------------------------------------
// 平台差异库（供宿主 NyaNyaBot 与本 crate 共用）
//
// 历史说明：这套表最初写在 Connect 的 downstream 里，但宿主的
// OneBot 传输（forwardws / httpapi / httpwebhook / reversews）同样
// 直连 IM 服务端，两侧各自实现会导致行为漂移。
//
// 因此它被提升为公开导出 —— 任何走 OneBot v11 的代码路径
// （无论是 Connect 的 downstream 还是宿主自己的传输）都查同一份表。
// ---------------------------------------------------------------------------
pub use downstream::provider as platform;
pub use downstream::provider::{
    ImProvider, ProviderQuirks, detect_provider, provider_from_version_info,
};
/// 私有 API 归属表 + 判定。
pub mod private_api {
    pub use crate::downstream::private_api::{
        ActionLookup, ProviderId, PRIVATE_ACTIONS, STANDARD_OB11_ACTIONS, is_known_private,
        lookup,
    };
}

/// 「动作在当前平台不支持」的统一失败 retcode。
///
/// 宿主侧的 `protocol::UNSUPPORTED_ACTION_RETCODE` 与此值必须一致；
/// Connect 侧拦截也用同一个值，插件在任何路径下拿到的失败语义相同。
pub const UNSUPPORTED_ACTION_RETCODE: i64 = 1404;

// Satori⇄OneBot 双向翻译（完整版，从宿主 satori/translate.rs + element.rs 下沉）
pub use satori_translate::{translate_event, translate_action, CHANNEL_DIRECT};

// 共享工具集（escape_cq / constant_time_eq / check_inbound_token / jitter 等）
pub use shared::{
    check_inbound_token, constant_time_eq, escape_cq, jitter, next_request_id,
};

/// 链路级错误码。
///
/// 与 `.agents/docs/connect-protocol.md` 第 8 节一致。
/// 注意 `KeyIdUnknown` 与 `VersionMismatch` **不应触发自动重连**：
/// 重试无用，只会刷日志，必须人工介入（重新配对 / 升级）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum LinkError {
    Ok = 0,
    Unknown = -1,
    KeyIdUnknown = -2,
    HandshakeFailed = -3,
    VersionMismatch = -4,
    FrameTooLarge = -5,
    ReplayDetected = -6,
    HeartbeatTimeout = -7,
    Backpressure = -8,
}

impl LinkError {
    /// 该错误是否值得自动重连。
    pub const fn is_retryable(self) -> bool {
        !matches!(self, LinkError::KeyIdUnknown | LinkError::VersionMismatch)
    }

    /// 面向日志的稳定名称。
    pub const fn as_str(self) -> &'static str {
        match self {
            LinkError::Ok => "OK",
            LinkError::Unknown => "UNKNOWN",
            LinkError::KeyIdUnknown => "KEY_ID_UNKNOWN",
            LinkError::HandshakeFailed => "HANDSHAKE_FAILED",
            LinkError::VersionMismatch => "VERSION_MISMATCH",
            LinkError::FrameTooLarge => "FRAME_TOO_LARGE",
            LinkError::ReplayDetected => "REPLAY_DETECTED",
            LinkError::HeartbeatTimeout => "HEARTBEAT_TIMEOUT",
            LinkError::Backpressure => "BACKPRESSURE",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_errors_are_not_retryable() {
        // 这两类错误重试无用，必须人工介入
        assert!(!LinkError::KeyIdUnknown.is_retryable());
        assert!(!LinkError::VersionMismatch.is_retryable());
    }

    #[test]
    fn transient_errors_are_retryable() {
        assert!(LinkError::HandshakeFailed.is_retryable());
        assert!(LinkError::HeartbeatTimeout.is_retryable());
        assert!(LinkError::ReplayDetected.is_retryable());
        assert!(LinkError::Backpressure.is_retryable());
        assert!(LinkError::Unknown.is_retryable());
    }

    #[test]
    fn error_codes_match_protocol_doc() {
        assert_eq!(LinkError::Ok as i32, 0);
        assert_eq!(LinkError::KeyIdUnknown as i32, -2);
        assert_eq!(LinkError::HandshakeFailed as i32, -3);
        assert_eq!(LinkError::VersionMismatch as i32, -4);
        assert_eq!(LinkError::Backpressure as i32, -8);
    }
}