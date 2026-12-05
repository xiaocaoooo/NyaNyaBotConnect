//! IM 提供者识别与差异适配。
//!
//! # 背景
//!
//! Connect 的下游虽然名义上都走 OneBot v11（Lagrange 除外，走 Milky），
//! 但各实现在**能力面**上有真实差异。典型如 PicoOnebot 不支持群管理，
//! LLBot 继承了 LLOneBot 的大量扩展动作。
//!
//! 与其让插件在调用失败后猜测原因，不如由 Connect 在连接建立时探测一次
//! 提供者身份，之后把「该平台不支持的动作」**在本地直接拦截**，
//! 返回结构化失败（retcode 1404）——插件拿到的失败语义与宿主侧
//! `UNSUPPORTED_ACTION_RETCODE` 约定完全一致，保持无感。
//!
//! # 识别依据
//!
//! OneBot v11 的 `get_version_info` 返回 `app_name`；Milky 的 `get_impl_info`
//! 返回协议端实现信息。本模块按关键词**大小写不敏感地包含匹配**，
//! 因为各家版本演进中 app_name 存在变体（如 "LLOneBot" 与 "llbot"）。

use serde_json::Value;

/// 已知 IM 提供者。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImProvider {
    /// NapCat —— OneBot v11，标准四形态传输。
    NapCat,
    /// LuckyLillia / LLBot —— OneBot 11 + Milky + Satori，
    /// 继承 LLOneBot 扩展动作（闪传文件、群相册、Protobuf 等）。
    LuckyLillia,
    /// SnowLuma —— OneBot v11，TypeScript 互操作运行时，附 WebUI/SDK/MCP。
    SnowLuma,
    /// PicoOnebot —— Android 原生 OneBot v11，极轻量。
    /// **不支持群管理、戳一戳、频道**。
    PicoOnebot,
    /// Lagrange.Core（V2）—— 走 Milky 协议而非 OneBot 11。
    Lagrange,
    /// 未识别的实现：保留原始名称，行为按「标准 OneBot/Milky」处理。
    /// 不因未识别而拒绝连接——OneBot 是开放标准，兼容实现可以无限多。
    Unknown(String),
}

impl ImProvider {
    /// 展示名。
    pub fn name(&self) -> &str {
        match self {
            Self::NapCat => "NapCat",
            Self::LuckyLillia => "LuckyLillia",
            Self::SnowLuma => "SnowLuma",
            Self::PicoOnebot => "PicoOnebot",
            Self::Lagrange => "Lagrange",
            Self::Unknown(s) => s.as_str(),
        }
    }

    /// 该提供者是否走 Milky 协议（决定识别时调用哪个版本信息接口）。
    pub fn speaks_milky(&self) -> bool {
        matches!(self, Self::Lagrange)
    }
}

/// 从 `get_version_info` / `get_impl_info` 的 `app_name` 归一化识别提供者。
///
/// 大小写不敏感的**包含**匹配——各家版本演进中名称有变体
/// （"LLOneBot" / "llbot" / "LuckyLillia"）。
pub fn detect_provider(app_name: &str) -> ImProvider {
    let n = app_name.trim().to_lowercase();
    if n.contains("napcat") {
        ImProvider::NapCat
    } else if n.contains("llbot") || n.contains("lucky") || n.contains("llonebot") {
        ImProvider::LuckyLillia
    } else if n.contains("snowluma") || n.contains("snow") {
        ImProvider::SnowLuma
    } else if n.contains("pico") {
        ImProvider::PicoOnebot
    } else if n.contains("lagrange") {
        ImProvider::Lagrange
    } else if n.is_empty() {
        ImProvider::Unknown("(empty app_name)".into())
    } else {
        ImProvider::Unknown(app_name.trim().to_string())
    }
}

/// 从一条版本信息响应中提取提供者。
///
/// 同时适配两种形状（字段名各家略有出入）：
/// ```json
/// {"app_name": "NapCat", "app_version": "4.16.0", "protocol_version": "v11"}
/// {"impl_name": "lagrange", "version": "..."}
/// ```
pub fn provider_from_version_info(info: &Value) -> ImProvider {
    // OneBot/Milky 响应有两种形状：
    //   原始 data 对象：{"app_name": "NapCat", ...}
    //   完整响应体：    {"status":"ok","data":{"app_name":"NapCat",...}}
    // 先在顶层找，找不到再看 data 里面。
    for src in [Some(info), info.get("data").filter(|d| d.is_object())] {
        let Some(src) = src else { continue };
        for key in ["app_name", "impl_name", "implementation", "name"] {
            if let Some(s) = src.get(key).and_then(Value::as_str) {
                return detect_provider(s);
            }
        }
    }
    ImProvider::Unknown("(version_info 无可识别字段)".into())
}

/// 平台能力差异。
///
/// 调用方在发送前根据这张表**本地拦截**不支持的动作——
/// 这是节省无谓网络往返、并给插件一致失败语义的关键。
#[derive(Debug, Clone)]
pub struct ProviderQuirks {
    /// 平台标识，用于私有 API 归属表查询。
    /// `None` = Unknown 或 Lagrange（走 Milky，OneBot 私有表不适用）。
    provider: Option<super::private_api::ProviderId>,
    /// 群管理（禁言/踢人/设头衔/设管理员）。
    /// PicoOnebot 明确不支持（官方 README 列为待开发）。
    pub group_admin: bool,
    /// 戳一戳（poke/nudge）。PicoOnebot 不支持。
    pub nudge: bool,
    /// 该实现自带超出 OneBot v11 标准的扩展动作
    /// （LLBot/LLOneBot 的闪传文件、群相册、Protobuf 等）。
    /// 为 false 时调用扩展动作会得到 1404，属预期行为。
    pub extended_api: bool,
    /// 事件流是否可靠。Lagrange 的事件转换仍在实现中
    /// （`group_invitation` 之后的若干类型未完成），标记提醒。
    pub events_stable: bool,
}

impl ProviderQuirks {
    pub fn of(provider: &ImProvider) -> Self {
        let pid = match provider {
            ImProvider::NapCat => Some(super::private_api::ProviderId::NapCat),
            ImProvider::LuckyLillia => Some(super::private_api::ProviderId::LuckyLillia),
            ImProvider::SnowLuma => Some(super::private_api::ProviderId::SnowLuma),
            ImProvider::PicoOnebot => Some(super::private_api::ProviderId::PicoOnebot),
            // Lagrange 走 Milky 协议；Unknown 无从归属
            ImProvider::Lagrange | ImProvider::Unknown(_) => None,
        };

        let (group_admin, nudge, extended_api, events_stable) = match provider {
            ImProvider::PicoOnebot => (false, false, false, true),
            ImProvider::Lagrange => (true, false, false, false),
            // 未识别/NapCat/LLBot/SnowLuma：按标准全能力假设——
            // 宁可发出请求让协议端拒绝，也不在本地错拦实际可用的动作。
            _ => (true, true, true, true),
        };

        Self {
            provider: pid,
            group_admin,
            nudge,
            extended_api,
            events_stable,
        }
    }

    /// 提供者是否支持指定 action。
    ///
    /// 返回 `false` 时调用方应**本地直接拦截**，不发网络请求。
    pub fn supports(&self, action: &str) -> bool {
        // ── 第三层：私有 API 归属表 ──
        // 已收录的私有动作按归属表判断；未收录的放行（协议端自行裁决）。
        if let Some(pid) = &self.provider {
            if super::private_api::lookup(*pid, action)
                == super::private_api::ActionLookup::PrivateUnsupported
            {
                return false;
            }
            // Standard / PrivateSupported / Unknown → 落到维度判断或放行
        } else {
            // 平台未知或走 Milky：私有表不适用，仅按维度判断
        }

        // ── 第一层：维度能力（群管理 / 戳一戳）──
        // 群管理类：禁言、踢人、头衔、管理员、全体禁言
        if !self.group_admin
            && matches!(
                action,
                "set_group_ban"
                    | "set_group_whole_ban"
                    | "set_group_admin"
                    | "set_group_card"
                    | "set_group_special_title"
                    | "set_group_kick"
                    | "del_group_ban" // 部分实现的解除禁言别名
            )
        {
            return false;
        }

        // 戳一戳
        if !self.nudge && matches!(action, "group_poke" | "friend_poke" | "poke" | "send_poke") {
            return false;
        }

        // LLBot/LLOneBot 扩展动作：不认识的动作在这里不做白名单拦截，
        // 因为 OneBot 生态的动作名没有统一注册表；
        // extended_api=false 的平台对**任何**动作都按标准语义放行，
        // 由协议端自己返回它认可的错误。
        true
    }

    /// 识别后是否值得记一条 warn（用于 Lagrange 这类仍不稳的提供者）。
    pub fn stability_note(&self) -> Option<&'static str> {
        if !self.events_stable {
            Some("该提供者部分事件类型仍在实现中，事件流可能不完整")
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // ---- 识别 ----

    #[test]
    fn detects_napcat_variants() {
        assert_eq!(detect_provider("NapCat"), ImProvider::NapCat);
        assert_eq!(detect_provider("napcat"), ImProvider::NapCat);
        assert_eq!(detect_provider("NapCat.Shell"), ImProvider::NapCat);
    }

    #[test]
    fn detects_lucky_lillia_variants() {
        // LLOneBot 与 LLBot 是不同时代的名字，都要命中
        assert_eq!(detect_provider("LLOneBot"), ImProvider::LuckyLillia);
        assert_eq!(detect_provider("llbot"), ImProvider::LuckyLillia);
        assert_eq!(detect_provider("LuckyLillia 8.x"), ImProvider::LuckyLillia);
    }

    #[test]
    fn detects_snowluma_and_pico() {
        assert_eq!(detect_provider("SnowLuma"), ImProvider::SnowLuma);
        assert_eq!(detect_provider("snowluma runtime"), ImProvider::SnowLuma);
        assert_eq!(detect_provider("PicoOnebot"), ImProvider::PicoOnebot);
        assert_eq!(
            detect_provider("pico onebot on android"),
            ImProvider::PicoOnebot
        );
    }

    #[test]
    fn detects_lagrange() {
        assert_eq!(detect_provider("Lagrange.Core Milky"), ImProvider::Lagrange);
        assert!(detect_provider("lagrange").speaks_milky());
    }

    #[test]
    fn unknown_keeps_original_name() {
        match detect_provider("MyCustomBot") {
            ImProvider::Unknown(s) => assert_eq!(s, "MyCustomBot"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn empty_name_yields_explicit_unknown() {
        assert!(matches!(detect_provider(""), ImProvider::Unknown(_)));
        assert!(matches!(detect_provider("  "), ImProvider::Unknown(_)));
    }

    #[test]
    fn name_never_empty() {
        assert!(!detect_provider("Whatever").name().is_empty());
    }

    // ---- 从版本响应提取 ----

    #[test]
    fn provider_from_standard_app_name() {
        let info = json!({
            "app_name": "NapCat",
            "app_version": "4.16.0",
            "protocol_version": "v11"
        });
        assert_eq!(provider_from_version_info(&info), ImProvider::NapCat);
    }

    #[test]
    fn provider_from_impl_name_shape() {
        // Milky/Lagrange 形状
        let info = json!({ "impl_name": "lagrange-milky", "version": "2.0" });
        assert_eq!(provider_from_version_info(&info), ImProvider::Lagrange);
    }

    #[test]
    fn provider_from_fallback_keys() {
        let info = json!({ "implementation": "SnowLuma" });
        assert_eq!(provider_from_version_info(&info), ImProvider::SnowLuma);

        let info = json!({ "name": "pico" });
        assert_eq!(provider_from_version_info(&info), ImProvider::PicoOnebot);
    }

    #[test]
    fn provider_from_nested_data_shape() {
        // 完整 OneBot 响应体（最常见形态）：app_name 在 data 里
        let resp = json!({
            "status": "ok", "retcode": 0,
            "data": { "app_name": "PicoOnebot", "app_version": "0.1", "protocol_version": "v11" },
            "echo": "e1"
        });
        assert_eq!(provider_from_version_info(&resp), ImProvider::PicoOnebot);
    }

    #[test]
    fn provider_from_empty_info_is_unknown() {
        let info = json!({ "status": "ok", "data": null });
        assert!(matches!(
            provider_from_version_info(&info),
            ImProvider::Unknown(_)
        ));
    }

    // ---- 差异表 ----

    #[test]
    fn pico_onebot_lacks_group_admin() {
        let q = ProviderQuirks::of(&ImProvider::PicoOnebot);
        assert!(!q.group_admin);
        assert!(!q.nudge);
        for a in [
            "set_group_ban",
            "set_group_kick",
            "set_group_card",
            "set_group_admin",
        ] {
            assert!(!q.supports(a), "PicoOnebot 应拦截 {a}");
        }
        assert!(!q.supports("group_poke"));
        assert!(!q.supports("friend_poke"));
        // 基础消息不受影响
        assert!(q.supports("send_group_msg"));
        assert!(q.supports("get_group_list"));
    }

    #[test]
    fn napcat_has_full_capability() {
        let q = ProviderQuirks::of(&ImProvider::NapCat);
        assert!(q.group_admin && q.nudge && q.extended_api && q.events_stable);
        assert!(q.supports("set_group_ban"));
        assert!(q.supports("group_poke"));
        assert!(q.supports("send_group_msg"));
        assert!(q.stability_note().is_none());
    }

    #[test]
    fn lagrange_flags_unstable_events() {
        let q = ProviderQuirks::of(&ImProvider::Lagrange);
        assert!(!q.events_stable);
        assert!(q.stability_note().is_some());
        // Lagrange 走 Milky，OneBot 的 poke 语义不适用但也不必拦——
        // Milky 侧会自己按 protocol 归一化。
    }

    #[test]
    fn unknown_defaults_to_full_capability() {
        // 未知平台按全能力假设：宁可发出请求由协议端拒绝，
        // 也不要本地错误拦截实际可用的动作。
        let q = ProviderQuirks::of(&ImProvider::Unknown("WhateverBot".into()));
        assert!(q.group_admin && q.nudge && q.extended_api && q.events_stable);
        assert!(q.supports("set_group_ban"));
        assert!(q.supports("send_group_msg"));
    }

    #[test]
    fn every_quirk_supports_all_basic_actions() {
        // 任何平台都不得拦截基础收发/查询，否则等于砍掉机器人核心能力
        let basics = [
            "send_group_msg",
            "send_private_msg",
            "send_msg",
            "get_group_list",
            "get_group_member_list",
            "get_login_info",
            "get_msg",
            "delete_msg",
            "get_image",
        ];
        for p in [
            ImProvider::NapCat,
            ImProvider::LuckyLillia,
            ImProvider::SnowLuma,
            ImProvider::PicoOnebot,
            ImProvider::Lagrange,
            ImProvider::Unknown("x".into()),
        ] {
            let q = ProviderQuirks::of(&p);
            for a in basics {
                assert!(q.supports(a), "{:?} 不应拦截基础动作 {a}", p);
            }
        }
    }
}
