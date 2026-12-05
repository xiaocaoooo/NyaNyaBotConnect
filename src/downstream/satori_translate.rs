//! Satori → OneBot v11 事件翻译。
//!
//! # 为什么必须翻译
//!
//! 上游 NyaNyaBot 只认 OneBot v11 形状的事件。Satori 的结构差异很大：
//!
//! | 维度 | Satori | OneBot v11 |
//! |---|---|---|
//! | 事件类型 | `type: "message-created"` | `post_type: "message"` + `message_type` |
//! | 频道 | `channel: { id, type }`，`type` 是**数字** | `group_id` / `message_type` 字符串 |
//! | 用户 | `user: { id, name }` | `user_id` |
//! | 消息 | 段数组 `[{type, attrs}]` | `message` + **`raw_message`（CQ 码）** |
//! | 去重键 | `id` | `real_seq` |
//!
//! **`raw_message` 是硬依赖**：`query` 插件靠 `[CQ:at,...]` 匹配命令，
//! 缺了它命令永远不触发。`real_seq` 是去重键，缺了会重复处理。
//!
//! # `Channel.Type` 取值
//!
//! `TEXT=0, DIRECT=1, CATEGORY=2, VOICE=3`。
//! `DIRECT` 是私聊（一对一），其余按群聊处理 —— 与宿主侧适配器的判定一致。

use serde_json::{Value, json};

/// Satori `Channel.Type::DIRECT`，即私聊。
const CHANNEL_DIRECT: i64 = 1;

/// 把一条 Satori 事件翻译成 OneBot v11 形状。
///
/// 非消息类事件（如 `guild-added`）翻译成对应的 OneBot `notice`，
/// 无法识别的类型返回 `None` —— **宁可丢弃也不伪造**，避免上游收到语义错误的事件。
pub fn event_to_onebot(ev: &Value) -> Option<Value> {
    let kind = ev.get("type").and_then(Value::as_str)?;
    let self_id = ev.get("self_id").and_then(Value::as_i64).unwrap_or(0);
    let time = ev
        .get("timestamp")
        .and_then(Value::as_i64)
        .map(|ms| ms / 1000)
        .unwrap_or(0);

    match kind {
        // 线上只用 message-created；`message` 是兼容别名
        "message-created" | "message" => {
            let channel = ev.get("channel")?;
            let channel_type = channel.get("type").and_then(Value::as_i64).unwrap_or(0);
            let channel_id = channel
                .get("id")
                .and_then(|v| v.as_str().map(str::to_string).or_else(|| {
                    v.as_i64().map(|n| n.to_string())
                }))
                .unwrap_or_default();
            let user = ev.get("user")?;
            let user_id = id_of(user.get("id"))?;
            let message_type = if channel_type == CHANNEL_DIRECT {
                "private"
            } else {
                "group"
            };

            // 消息段 → CQ 码 + 纯文本
            let elements = ev
                .get("message")
                .and_then(|m| m.get("elements"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let raw_message = elements_to_cq(&elements);
            let plain = elements_to_text(&elements);

            let mut out = json!({
                "post_type": "message",
                "message_type": message_type,
                "self_id": self_id,
                "time": time,
                "user_id": user_id,
                "message": plain,
                "raw_message": raw_message,
                // 去重键：Satori 的 message.id
                "real_seq": ev.get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
                    .unwrap_or_default(),
            });

            // 群聊才有 group_id
            if message_type == "group"
                && let Ok(gid) = channel_id.parse::<i64>()
            {
                out["group_id"] = json!(gid);
            }

            // 保留发送者昵称，便于下游展示
            if let Some(name) = user.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                out["sender"] = json!({ "nickname": name, "user_id": user_id });
            }

            Some(out)
        }

        // 成员变动等 → OneBot notice
        "guild-member-added" | "guild-member-removed" => {
            let sub = if kind.ends_with("added") {
                "increase"
            } else {
                "decrease"
            };
            Some(json!({
                "post_type": "notice",
                "notice_type": format!("group_{sub}"),
                "self_id": self_id,
                "time": time,
                "user_id": id_of(ev.get("user").and_then(|u| u.get("id"))).unwrap_or(0),
                "group_id": id_of(ev.get("guild").and_then(|g| g.get("id"))).unwrap_or(0),
            }))
        }

        // 未识别的类型：明确丢弃
        _ => None,
    }
}

/// `id` 可能是字符串或数字，统一取成 i64。
fn id_of(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// 消息段 → CQ 码字符串（OneBot 的 `raw_message`）。
fn elements_to_cq(elements: &[Value]) -> String {
    let mut out = String::new();
    for el in elements {
        let ty = el.get("type").and_then(Value::as_str).unwrap_or("");
        let attrs = el.get("attrs").cloned().unwrap_or(json!({}));
        match ty {
            "text" => {
                let content = attrs.get("content").and_then(Value::as_str).unwrap_or("");
                out.push_str(&escape_cq(content));
            }
            "at" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:at,qq={id}]"));
            }
            "img" | "image" => {
                let src = attrs
                    .get("src")
                    .or_else(|| attrs.get("url"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(&format!("[CQ:image,file={src}]"));
            }
            "face" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:face,id={id}]"));
            }
            "quote" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:reply,id={id}]"));
            }
            "br" => out.push('\n'),
            other => {
                // 未知段：保留类型但带上原始 attrs，便于排查
                out.push_str(&format!("[CQ:{other}]"));
            }
        }
    }
    out
}

/// 消息段 → 纯文本（OneBot 的 `message` 字段在群聊里也用 CQ 码，
/// 这里给一份可读版本供插件直接展示）。
fn elements_to_text(elements: &[Value]) -> String {
    let mut out = String::new();
    for el in elements {
        match el.get("type").and_then(Value::as_str).unwrap_or("") {
            "text" => {
                let c = el
                    .get("attrs")
                    .and_then(|a| a.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(c);
            }
            "at" => {
                let id = el
                    .get("attrs")
                    .and_then(|a| a.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(&format!("[CQ:at,qq={id}]"));
            }
            "br" => out.push('\n'),
            _ => {}
        }
    }
    out
}

/// CQ 码里的 `&` `[` `]` `,` 需要转义，否则会被解析成段。
fn escape_cq(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('[', "&#91;")
        .replace(']', "&#93;")
        .replace(',', "&#44;")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group_event() -> Value {
        json!({
            "id": 1,
            "type": "message-created",
            "platform": "LLBot",
            "self_id": 10001,
            "timestamp": 1_700_000_000_000i64,
            "channel": { "id": "42", "type": 0 },
            "user": { "id": "7", "name": "小明" },
            "message": {
                "id": "m-99",
                "elements": [
                    { "type": "at", "attrs": { "id": "10001" } },
                    { "type": "text", "attrs": { "content": " 你好" } }
                ]
            }
        })
    }

    #[test]
    fn group_message_maps_to_onebot() {
        let out = event_to_onebot(&group_event()).expect("should translate");
        assert_eq!(out["post_type"], json!("message"));
        assert_eq!(out["message_type"], json!("group"));
        assert_eq!(out["group_id"], json!(42));
        assert_eq!(out["user_id"], json!(7));
        assert_eq!(out["self_id"], json!(10001));
        // raw_message 是命令匹配的硬依赖
        assert_eq!(out["raw_message"], json!("[CQ:at,qq=10001] 你好"));
        // real_seq 是去重键
        assert_eq!(out["real_seq"], json!("m-99"));
        // 时间戳从毫秒降到秒
        assert_eq!(out["time"], json!(1_700_000_000i64));
    }

    #[test]
    fn direct_channel_is_private() {
        let mut ev = group_event();
        ev["channel"] = json!({ "id": "7", "type": 1 });
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["message_type"], json!("private"));
        // 私聊不应有 group_id
        assert!(out.get("group_id").is_none());
    }

    #[test]
    fn cq_special_chars_are_escaped() {
        let mut ev = group_event();
        ev["message"]["elements"] = json!([{ "type": "text", "attrs": { "content": "a[CQ:x],b&c" } }]);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["raw_message"], json!("a&#91;CQ:x&#93;&#44;b&amp;c"));
    }

    #[test]
    fn image_and_face_become_cq() {
        let mut ev = group_event();
        ev["message"]["elements"] = json!([
            { "type": "img", "attrs": { "src": "https://a/b.png" } },
            { "type": "face", "attrs": { "id": "14" } }
        ]);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(
            out["raw_message"],
            json!("[CQ:image,file=https://a/b.png][CQ:face,id=14]")
        );
    }

    #[test]
    fn timestamp_absent_is_zero() {
        let mut ev = group_event();
        ev.as_object_mut().unwrap().remove("timestamp");
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["time"], json!(0));
    }

    #[test]
    fn unknown_type_is_dropped_not_faked() {
        let ev = json!({ "type": "reaction-added", "self_id": 1 });
        assert!(event_to_onebot(&ev).is_none());
    }

    #[test]
    fn member_added_becomes_notice() {
        let ev = json!({
            "type": "guild-member-added",
            "self_id": 10001,
            "timestamp": 1_700_000_000_000i64,
            "user": { "id": "8" },
            "guild": { "id": "42" }
        });
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["post_type"], json!("notice"));
        assert_eq!(out["notice_type"], json!("group_increase"));
        assert_eq!(out["group_id"], json!(42));
        assert_eq!(out["user_id"], json!(8));
    }

    #[test]
    fn sender_nickname_is_preserved() {
        let out = event_to_onebot(&group_event()).expect("translate");
        assert_eq!(out["sender"]["nickname"], json!("小明"));
    }

    #[test]
    fn message_alias_is_accepted() {
        let mut ev = group_event();
        ev["type"] = json!("message");
        assert!(event_to_onebot(&ev).is_some());
    }

    // ---- 以下为边界与异常输入：核心要求是「不 panic，且行为可预期」----

    #[test]
    fn missing_channel_is_dropped() {
        let mut ev = group_event();
        ev.as_object_mut().unwrap().remove("channel");
        assert!(event_to_onebot(&ev).is_none());
    }

    #[test]
    fn missing_user_is_dropped() {
        let mut ev = group_event();
        ev.as_object_mut().unwrap().remove("user");
        assert!(event_to_onebot(&ev).is_none());
    }

    #[test]
    fn missing_user_id_is_dropped() {
        // 用户对象在但缺 id：没有 user_id 的消息对 OneBot 无意义
        let mut ev = group_event();
        ev["user"] = json!({ "name": "无ID" });
        assert!(event_to_onebot(&ev).is_none());
    }

    #[test]
    fn numeric_ids_are_accepted() {
        // Satori 的 id 可能是字符串也可能是数字，两种都要能取
        let mut ev = group_event();
        ev["user"]["id"] = json!(7);
        ev["channel"]["id"] = json!(42);
        ev["message"]["id"] = json!(99);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["user_id"], json!(7));
        assert_eq!(out["group_id"], json!(42));
        assert_eq!(out["real_seq"], json!("99"));
    }

    #[test]
    fn non_numeric_channel_id_keeps_message_without_group_id() {
        // 非数字频道 id（如某些平台用字符串）不应导致整条消息丢失
        let mut ev = group_event();
        ev["channel"]["id"] = json!("guild-abc");
        let out = event_to_onebot(&ev).expect("translate");
        assert!(out.get("group_id").is_none(), "无法解析时宁可不填");
        assert_eq!(out["message_type"], json!("group"));
    }

    #[test]
    fn missing_elements_yields_empty_raw_message() {
        let mut ev = group_event();
        ev.as_object_mut().unwrap().remove("message");
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["raw_message"], json!(""));
        assert_eq!(out["message"], json!(""));
        assert_eq!(out["real_seq"], json!(""));
    }

    #[test]
    fn unknown_element_type_is_kept_as_cq_placeholder() {
        let mut ev = group_event();
        ev["message"]["elements"] = json!([{ "type": "video", "attrs": {} }]);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["raw_message"], json!("[CQ:video]"));
    }

    #[test]
    fn br_element_becomes_newline() {
        let mut ev = group_event();
        ev["message"]["elements"] = json!([
            { "type": "text", "attrs": { "content": "第一行" } },
            { "type": "br" },
            { "type": "text", "attrs": { "content": "第二行" } }
        ]);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["raw_message"], json!("第一行\n第二行"));
    }

    #[test]
    fn missing_type_is_dropped() {
        let ev = json!({ "self_id": 1 });
        assert!(event_to_onebot(&ev).is_none());
    }

    #[test]
    fn message_without_id_has_empty_real_seq() {
        // 缺 message.id 时 real_seq 为空串；不能 panic
        let mut ev = group_event();
        ev["message"].as_object_mut().unwrap().remove("id");
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["real_seq"], json!(""));
    }

    #[test]
    fn member_removed_becomes_decrease() {
        let ev = json!({
            "type": "guild-member-removed",
            "self_id": 1,
            "timestamp": 0,
            "user": { "id": "8" },
            "guild": { "id": "42" }
        });
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["notice_type"], json!("group_decrease"));
    }

    #[test]
    fn empty_text_content_is_handled() {
        let mut ev = group_event();
        ev["message"]["elements"] = json!([{ "type": "text", "attrs": {} }]);
        let out = event_to_onebot(&ev).expect("translate");
        assert_eq!(out["raw_message"], json!(""));
    }
}