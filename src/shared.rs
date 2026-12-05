//! 共享工具集：供本 crate 的 downstream 与宿主 NyaNyaBot 的适配器层共用。
//!
//! # 历史背景
//!
//! 在创建本模块之前，同一逻辑散布在多处（标注为「漂移源」）：
//!
//! | 工具 | 曾经的份数 | 位置 |
//! |---|---|---|
//! | `escape_cq` | 3 | `satori_translate` / `milky/translate`（宿主）/ `satori/translate`（宿主）|
//! | `constant_time_eq` | 3 | Connect `onebot_multi::ct_eq` ×2 + 宿主 `httpwebhook::constant_time_eq` |
//! | `token_ok` | 2 | Connect `onebot_multi::token_ok` + 宿主 `httpwebhook::check_token` |
//! | `jitter` | 4 | Connect `milky`/`satori`/`onebot` + 宿主 `forwardws` |
//!
//! 修复方式：全部收敛到本模块，导出为 `pub`，其余模块改用 `use` 引入。
//! 新逻辑如果要被两侧共用，**写在这里**，不要再复制到各自适配器里。

/// CQ 码特殊字符转义。
///
/// OneBot v11 的 CQ 码语法中，`&`、`[`、`]`、`,` 在参数值里都有语法含义，
/// 不转义会导致消息段解析歧义或 CQ 码注入。
///
/// # 漂移源说明
///
/// 此前 `satori_translate.rs` 用 HTML 实体名（`&amp;` / `&#91;` / `&#93;` / `&#44;`），
/// 宿主 `milky/translate.rs` 的一部分逻辑用 `\u` 转义 —— 两侧不同。
/// 本函数以 **go-cqhttp / OneBot v11 生态的事实标准**（HTML 实体名）为准。
pub fn escape_cq(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('[', "&#91;")
        .replace(']', "&#93;")
        .replace(',', "&#44;")
}

/// 恒定时间字符串比较。
///
/// 用于 token/secret 校验：普通 `==` 会在第一个不匹配的字符处提前返回，
/// 攻击者可借此逐字节猜测正确值（timing side channel）。
/// 逐字节异或累积后统一判零，时间与输入无关。
///
/// # 漂移源说明
///
/// 连接侧叫 `ct_eq`，宿主侧叫 `constant_time_eq`，实现相同。
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// 入站 token 校验：检查 `Authorization: Bearer` 头或 `?access_token=` 查询参数。
///
/// `expected` 为空表示不校验（仅适合内网/可信环境）。
/// 完全匹配用恒定时间比较，防时序侧信道。
///
/// # 漂移源说明
///
/// Connect 侧的 `token_ok` 返回 `bool`，宿主侧的 `check_token` 返回
/// `Result<(), String>`（带拒绝原因，供日志使用）。本版本统一返回
/// `Result<(), &'static str>`：`Ok(())` 通过、`Err(reason)` 带**稳定**的
/// 拒绝原因（不带任何用户输入，可安全写日志）。
pub fn check_inbound_token(
    expected: &str,
    headers: &axum::http::HeaderMap,
    query_token: Option<&str>,
) -> Result<(), &'static str> {
    if expected.is_empty() {
        return Ok(());
    }

    // Authorization: Bearer <token>（大小写不敏感的前缀）
    if let Some(raw) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .map(str::trim);
        if let Some(t) = token
            && constant_time_eq(t, expected)
        {
            return Ok(());
        }
    }

    // ?access_token=<token>
    if let Some(t) = query_token
        && constant_time_eq(t, expected)
    {
        return Ok(());
    }

    Err("invalid access token")
}

/// 指数退避叠加 ±20% 抖动。
///
/// 多个 bot 同时断线时，固定退避会让它们在同一秒一起重连，
/// 把协议端瞬间打出一个尖峰（惊群）。抖动把重连时间摊开。
///
/// # 使用约束
///
/// **返回值恒 ≥ 1**。`jitter(0)` 和 `jitter(1)` 都返回 `1`——
/// 上层调度器可以直接 `sleep(jitter(secs))` 而无需再 `max(1)`。
///
/// # 漂移源说明
///
/// 同一公式在 4 处独立实现（Connect ×3 + 宿主 ×1），本版本带完整文档。
pub fn jitter(secs: u64) -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let span = secs / 5; // 20%
    if span == 0 {
        return secs.max(1);
    }
    (secs - span + nanos % (span * 2 + 1)).max(1)
}

/// 生成一次性请求 id（echo 关联用）。
///
/// 格式：`{时间戳 hex}-{计数器 hex}`。碰撞域：进程内全局。
/// 不引入 `uuid` 依赖——进程内唯一性由原子计数器保证，
/// 跨进程唯一性由时间戳纳秒级保证（同一纳秒内两个进程的原子计数器恰好同步的概率极低）。
pub fn next_request_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{ts:x}-{n:x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- escape_cq ----

    #[test]
    fn escape_cq_encodes_all_four_specials() {
        assert_eq!(escape_cq("&"), "&amp;");
        assert_eq!(escape_cq("["), "&#91;");
        assert_eq!(escape_cq("]"), "&#93;");
        assert_eq!(escape_cq(","), "&#44;");
    }

    #[test]
    fn escape_cq_round_trip_safe() {
        // 用户发送 [CQ:x] 不会被解析为消息段
        let esc = escape_cq("[CQ:face,id=1]");
        assert!(!esc.starts_with('['), "转义后不应以裸 [ 开头");
        assert!(esc.contains("&#91;CQ:face"));
    }

    #[test]
    fn escape_cq_plain_text_unchanged() {
        assert_eq!(escape_cq("你好 world"), "你好 world");
    }

    // ---- constant_time_eq ----

    #[test]
    fn constant_time_eq_matches_semantics() {
        assert!(constant_time_eq("secret", "secret"));
        assert!(!constant_time_eq("secret", "secreu"));
        assert!(!constant_time_eq("a", "ab"));
        assert!(constant_time_eq("", ""));
    }

    #[test]
    fn constant_time_eq_same_length_different_content() {
        assert!(!constant_time_eq("aaaa", "aaab"));
        assert!(constant_time_eq("aaaa", "aaaa"));
    }

    // ---- check_inbound_token ----

    #[test]
    fn empty_expected_skips_validation() {
        let h = axum::http::HeaderMap::new();
        assert!(check_inbound_token("", &h, None).is_ok());
    }

    #[test]
    fn bearer_header_accepted() {
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer tok123".parse().unwrap(),
        );
        assert!(check_inbound_token("tok123", &h, None).is_ok());
    }

    #[test]
    fn lowercase_bearer_prefix_accepted() {
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            "bearer tok123".parse().unwrap(),
        );
        assert!(check_inbound_token("tok123", &h, None).is_ok());
    }

    #[test]
    fn query_param_accepted() {
        let h = axum::http::HeaderMap::new();
        assert!(check_inbound_token("tok", &h, Some("tok")).is_ok());
    }

    #[test]
    fn wrong_token_rejected_with_reason() {
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer wrong".parse().unwrap(),
        );
        let err = check_inbound_token("right", &h, None).unwrap_err();
        assert_eq!(err, "invalid access token");
    }

    #[test]
    fn no_token_rejected() {
        let h = axum::http::HeaderMap::new();
        assert!(check_inbound_token("any", &h, None).is_err());
    }

    // ---- jitter ----

    #[test]
    fn jitter_stays_within_twenty_percent() {
        for base in [1u64, 5, 10, 60] {
            let span = base / 5;
            for _ in 0..50 {
                let got = jitter(base);
                assert!(
                    got >= base.saturating_sub(span) && got <= base + span,
                    "jitter({base}) = {got} out of range"
                );
                assert!(got >= 1, "return value must never be zero");
            }
        }
    }

    #[test]
    fn jitter_handles_zero_and_one() {
        assert_eq!(jitter(0), 1);
        assert_eq!(jitter(1), 1);
    }

    // ---- next_request_id ----

    #[test]
    fn request_ids_are_unique() {
        assert_ne!(next_request_id(), next_request_id());
    }

    #[test]
    fn request_id_is_nonempty() {
        assert!(!next_request_id().is_empty());
    }
}
