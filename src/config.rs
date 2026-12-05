//! Connect 的运行配置。
//!
//! 与宿主的 `config.json` 分开：Connect 通常部署在另一个进程/机器上，
//! 配置生命周期独立，混在一起只会增加耦合。

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// 上游（NyaNyaBot）连接参数。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamConfig {
    /// 上游 WSS 地址，如 `ws://127.0.0.1:9443/connect`。
    pub url: String,
    /// 8 字节 key_id 的 hex 表示（16 个字符）。握手前以明文发送。
    pub key_id: String,
    /// 己方静态私钥（base64，32 字节）。
    pub private_key: String,
    /// 上游静态公钥（base64，32 字节）。
    pub remote_public_key: String,
    /// 这一对连接专属的预共享密钥（base64，32 字节）。
    pub psk: String,
}

/// 下游（IM 协议端）参数。按 `kind` 取用对应字段。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownstreamConfig {
    /// `onebot` / `milky` / `satori`。
    pub kind: String,
    /// OneBot 正向 WS 地址。
    #[serde(default)]
    pub url: String,
    /// Milky / Satori 的 HTTP 端点。
    #[serde(default)]
    pub endpoint: String,
    /// Satori 的 `Satori-Platform` 头。
    #[serde(default)]
    pub platform: String,
    /// Satori 的 `Satori-User-ID` 头（机器人 QQ 号）。
    #[serde(default)]
    pub user_id: i64,
    #[serde(default)]
    pub access_token: String,

    // ---- 以下仅 kind=onebot 时生效：多形态 ----
    /// 我们监听、协议端连入的反向 WS 地址。
    #[serde(default)]
    pub reverse_ws_listen: String,
    /// 协议端 HTTP API 根地址。
    #[serde(default)]
    pub http_api_base: String,
    /// 我们监听、协议端推送事件的 Webhook 地址。
    #[serde(default)]
    pub http_webhook_listen: String,
}

/// WebUI 配置。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WebUiConfig {
    /// 监听地址；空表示不启用 WebUI。
    #[serde(default)]
    pub listen_addr: String,
}

/// 顶层配置。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub upstream: UpstreamConfig,
    pub downstream: DownstreamConfig,
    /// 管理界面；缺省不启用。
    #[serde(default)]
    pub webui: WebUiConfig,
}

impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read config '{path}'"))?;
        serde_json::from_str(&raw).with_context(|| format!("invalid config '{path}'"))
    }

    /// 解析 key_id（16 位 hex → 8 字节）。
    pub fn key_id_bytes(&self) -> Result<[u8; crate::session::KEY_ID_LEN]> {
        let s = self.upstream.key_id.trim();
        if s.len() != crate::session::KEY_ID_LEN * 2 {
            anyhow::bail!(
                "key_id must be {} hex chars, got {}",
                crate::session::KEY_ID_LEN * 2,
                s.len()
            );
        }
        let mut out = [0u8; crate::session::KEY_ID_LEN];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
                .with_context(|| format!("key_id is not valid hex: {s}"))?;
        }
        Ok(out)
    }
}

/// 解 base64 密钥材料。
pub fn b64(s: &str, what: &str) -> Result<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(s.trim())
        .with_context(|| format!("{what} is not valid base64"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Config {
        Config {
            upstream: UpstreamConfig {
                url: "ws://127.0.0.1:9443/connect".into(),
                key_id: "0011223344556677".into(),
                private_key: "AAAA".into(),
                remote_public_key: "AAAA".into(),
                psk: "AAAA".into(),
            },
            downstream: DownstreamConfig {
                kind: "onebot".into(),
                url: "ws://127.0.0.1:3001".into(),
                endpoint: String::new(),
                platform: String::new(),
                user_id: 0,
                access_token: String::new(),
                reverse_ws_listen: String::new(),
                http_api_base: String::new(),
                http_webhook_listen: String::new(),
            },
            webui: WebUiConfig::default(),
        }
    }

    #[test]
    fn key_id_parses_hex() {
        let c = sample();
        assert_eq!(
            c.key_id_bytes().unwrap(),
            [0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77]
        );
    }

    #[test]
    fn key_id_wrong_length_is_rejected() {
        let mut c = sample();
        c.upstream.key_id = "aabb".into();
        assert!(c.key_id_bytes().is_err());
    }

    #[test]
    fn key_id_non_hex_is_rejected() {
        let mut c = sample();
        c.upstream.key_id = "zzzzzzzzzzzzzzzz".into();
        assert!(c.key_id_bytes().is_err());
    }

    #[test]
    fn b64_decodes_and_reports_bad_input() {
        assert!(b64("AAAA", "psk").is_ok());
        assert!(b64("!!!", "psk").is_err());
    }

    #[test]
    fn key_id_accepts_uppercase_hex() {
        let mut c = sample();
        c.upstream.key_id = "AABBCCDDEEFF0011".into();
        assert_eq!(
            c.key_id_bytes().unwrap(),
            [0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x00, 0x11]
        );
    }

    #[test]
    fn key_id_with_surrounding_whitespace_is_trimmed() {
        // 用户从文档复制时常带空格/换行
        let mut c = sample();
        c.upstream.key_id = "  0011223344556677  ".into();
        assert!(c.key_id_bytes().is_ok());
    }

    #[test]
    fn load_missing_file_reports_path() {
        let err = Config::load("/nonexistent/connect.json").unwrap_err();
        assert!(err.to_string().contains("connect.json"), "{err}");
    }

    #[test]
    fn load_rejects_invalid_json() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("bad.json");
        std::fs::write(&p, "{ not json").unwrap();
        let err = Config::load(p.to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("invalid config"), "{err}");
    }

    #[test]
    fn webui_section_is_optional() {
        // 老配置没有 webui 段也必须能读
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.json");
        std::fs::write(
            &p,
            json!({
                "upstream": {
                    "url": "ws://x", "key_id": "0011223344556677",
                    "private_key": "AAAA", "remote_public_key": "AAAA", "psk": "AAAA"
                },
                "downstream": { "kind": "onebot", "url": "ws://y" }
            })
            .to_string(),
        )
        .unwrap();
        let cfg = Config::load(p.to_str().unwrap()).expect("should load");
        assert!(cfg.webui.listen_addr.is_empty(), "缺省应为空=不启用");
    }

    #[test]
    fn onebot_multi_fields_default_to_empty() {
        // 只配正向 WS 的老写法不能被多形态字段干扰
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.json");
        std::fs::write(
            &p,
            json!({
                "upstream": {
                    "url": "ws://x", "key_id": "0011223344556677",
                    "private_key": "AAAA", "remote_public_key": "AAAA", "psk": "AAAA"
                },
                "downstream": { "kind": "onebot", "url": "ws://y" }
            })
            .to_string(),
        )
        .unwrap();
        let cfg = Config::load(p.to_str().unwrap()).unwrap();
        assert!(cfg.downstream.reverse_ws_listen.is_empty());
        assert!(cfg.downstream.http_api_base.is_empty());
        assert!(cfg.downstream.http_webhook_listen.is_empty());
    }
}
