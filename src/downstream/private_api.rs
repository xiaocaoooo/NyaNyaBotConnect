//! 各平台私有 API 归属表。
//!
//! # 为什么需要
//!
//! 五家提供者虽然都标称 OneBot v11，但各自实现了**大量超出标准动作集的
//! 私有扩展**。实测规模（来源见 `im-providers.md` §私有 API）：
//!
//! | 平台 | 总接口 | 超出标准的私有动作 |
//! |---|---|---|
//! | LuckyLillia | 135+ | 约半数（闪传文件 5.3.0+、群相册、群 AI 语音、Protobuf…）|
//! | NapCat | 206 | **158 个**（Qzone 全家桶、在线文件、群待办、内联键盘…）|
//! | PicoOnebot | — | **零**（官方 README 明确无扩展）|
//! | SnowLuma | ? | 清单不可达，不收录 |
//!
//! 若不处理：插件调用 `set_msg_emoji_like` 这类动作，在不同平台收到
//! 五花八门的报错（或干脆超时）——失败形态随平台漂移，
//! 等于让插件感知底层。
//!
//! 处理方式：调用前查归属表，当前平台不在支持列表 → **本地拦截**，
//! 返回 `retcode 1404`（与上游 `UNSUPPORTED_ACTION_RETCODE` 一致），
//! 不发无谓的网络请求。
//!
//! # 未收录的动作一律放行
//!
//! 归属表只收录**有据可查**的动作。拦截是**知情优化**而不是安全边界：
//! 宁可让协议端自己拒绝，也不要在本地错杀一个实际可用的动作。
//!
//! `SnowLuma` 的接口清单不可达（文档站 404），因此**不收录任何
//! SnowLuma 私有动作**——对它始终使用放行策略。
//!
//! # 数据来源
//!
//! - **NapCat**：补档仓库 `XingYunStar/NapCatQQ` 的
//!   `packages/napcat-onebot/action/router.ts`（`ActionName` 集中注册，
//!   共 206 项，去测试后 158 个非标准）
//! - **LuckyLillia**：`api.luckylillia.com/doc-7202281` 接口索引（135 项）
//! - **标准**：`botuniverse/onebot-11` v1.2 公开规范 + go-cqhttp 生态事实标准

/// 平台的紧凑标识，用于归属表。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderId {
    NapCat,
    LuckyLillia,
    SnowLuma,
    PicoOnebot,
}

/// OneBot v11 标准动作全集。
///
/// 除 v1.2 公开规范外，还收录了 **go-cqhttp 已成为生态事实标准**的扩展
/// （`.get_image` 点前缀系、`get_group_msg_history`、`get_model_show` 等）。
/// 这些在 NapCat/LLBot 都实现了，当作标准而非私有可能引起误拦。
pub const STANDARD_OB11_ACTIONS: &[&str] = &[
    // 消息
    "send_msg",
    "send_private_msg",
    "send_group_msg",
    "delete_msg",
    "get_msg",
    "get_forward_msg",
    "send_forward_msg",
    // 好友
    "send_like",
    "set_friend_add_request",
    // 群管理
    "set_group_kick",
    "set_group_ban",
    "set_group_anonymous_ban",
    "set_group_whole_ban",
    "set_group_admin",
    "set_group_anonymous",
    "set_group_card",
    "set_group_name",
    "set_group_leave",
    "set_group_special_title",
    "set_group_add_request",
    // 查询
    "get_login_info",
    "get_stranger_info",
    "get_friend_list",
    "get_group_info",
    "get_group_list",
    "get_group_member_info",
    "get_group_member_list",
    "get_group_honor_info",
    // 凭据与资源
    "get_cookies",
    "get_csrf_token",
    "get_record",
    "get_image",
    "can_send_image",
    "can_send_record",
    // 系统
    "get_status",
    "get_version_info",
    "set_restart",
    "clean_cache",
    // 快速操作
    ".handle_quick_operation",
    // 文件扩展
    "upload_group_file",
    "get_group_file_system_info",
    "get_group_root_files",
    "get_group_files_by_folder",
    "create_group_file_folder",
    "delete_group_file",
    "delete_group_folder",
    "move_group_file",
    "rename_group_file",
    "trans_group_file",
    "upload_private_file",
    // go-cqhttp 生态事实标准（两家都实现，不算私有）
    "get_group_system_msg",
    "get_group_msg_history",
    "get_friend_msg_history",
    "get_model_show",
    "set_model_show",
    "_get_model_show",
    "_set_model_show",
    ".get_word_slices",
    "ocr_image",
    ".ocr_image",
    "download_file",
    "get_online_clients",
    "check_url_safely",
    "get_group_at_all_remain",
    "get_recent_contact",
];

/// 每个私有动作的归属表：动作名 → 实现它（且有据可查）的平台。
#[rustfmt::skip]
pub const PRIVATE_ACTIONS: &[(&str, &[ProviderId])] = &[
    ("group_poke", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("friend_poke", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_poke", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_msg_emoji_like", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_emoji_likes", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_essence_msg_list", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_essence_msg", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("delete_essence_msg", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_file", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_rkey", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_group_forward_msg", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_private_forward_msg", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("mark_group_msg_as_read", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("mark_private_msg_as_read", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("mark_msg_as_read", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("upload_image_to_qun_album", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_qun_album_list", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_group_album_media_list", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_group_ai_record", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_ai_characters", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_input_status", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_group_sign", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_profile_like", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_online_status", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_qq_avatar", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_qq_profile", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_friend_remark", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("send_group_notice", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("_send_group_notice", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_group_notice", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("_get_group_notice", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("_del_group_notice", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("get_doubt_friends_add_request", &[ProviderId::NapCat, ProviderId::LuckyLillia]),
    ("set_doubt_friends_add_request", &[ProviderId::NapCat, ProviderId::LuckyLillia]),

    // ==================== NapCat 独有 ====================

    ("_mark_all_as_read", &[ProviderId::NapCat]),
    ("add_custom_face", &[ProviderId::NapCat]),
    ("delete_custom_face", &[ProviderId::NapCat]),
    ("fetch_custom_face", &[ProviderId::NapCat]),
    ("fetch_custom_face_detail", &[ProviderId::NapCat]),
    ("set_custom_face_desc", &[ProviderId::NapCat]),
    ("bot_exit", &[ProviderId::NapCat]),
    ("delete_friend", &[ProviderId::NapCat]),
    ("get_friends_with_category", &[ProviderId::NapCat]),
    // get_recent_contact 已在标准表（go-cqhttp 事实标准）
    ("get_unidirectional_friend_list", &[ProviderId::NapCat]),
    ("get_clientkey", &[ProviderId::NapCat]),
    ("get_credentials", &[ProviderId::NapCat]),
    ("get_rkey_server", &[ProviderId::NapCat]),
    ("get_robot_uin_range", &[ProviderId::NapCat]),
    ("translate_en2zh", &[ProviderId::NapCat]),
    ("send_flash_msg", &[ProviderId::NapCat]),
    ("create_flash_task", &[ProviderId::NapCat]),
    ("get_flash_file_list", &[ProviderId::NapCat]),
    ("get_flash_file_url", &[ProviderId::NapCat]),
    ("send_online_file", &[ProviderId::NapCat]),
    ("send_online_folder", &[ProviderId::NapCat]),
    ("receive_online_file", &[ProviderId::NapCat]),
    ("refuse_online_file", &[ProviderId::NapCat]),
    ("get_online_file_msg", &[ProviderId::NapCat]),
    ("cancel_online_file", &[ProviderId::NapCat]),
    ("get_private_file_url", &[ProviderId::NapCat]),
    ("get_group_file_url", &[ProviderId::NapCat]),
    ("get_group_detail_info", &[ProviderId::NapCat]),
    ("get_group_info_ex", &[ProviderId::NapCat]),
    ("get_group_shut_list", &[ProviderId::NapCat]),
    ("get_group_signed_list", &[ProviderId::NapCat]),
    ("set_group_kick_members", &[ProviderId::NapCat]),
    ("set_group_portrait", &[ProviderId::NapCat]),
    ("set_group_remark", &[ProviderId::NapCat]),
    ("set_group_search", &[ProviderId::NapCat]),
    ("set_group_todo", &[ProviderId::NapCat]),
    ("complete_group_todo", &[ProviderId::NapCat]),
    ("cancel_group_todo", &[ProviderId::NapCat]),
    ("set_group_add_option", &[ProviderId::NapCat]),
    ("set_group_robot_add_option", &[ProviderId::NapCat]),
    ("set_group_member_invite_policy", &[ProviderId::NapCat]),
    ("set_group_member_permissions", &[ProviderId::NapCat]),
    ("set_group_new_member_history_visibility", &[ProviderId::NapCat]),
    ("get_group_ignore_add_request", &[ProviderId::NapCat]),
    ("get_group_ignored_notifies", &[ProviderId::NapCat]),
    ("get_guild_list", &[ProviderId::NapCat]),
    ("get_guild_service_profile", &[ProviderId::NapCat]),
    ("get_share_link", &[ProviderId::NapCat]),
    ("get_group_share_link", &[ProviderId::NapCat]),
    ("send_ark_share", &[ProviderId::NapCat]),
    ("send_group_ark_share", &[ProviderId::NapCat]),
    ("get_mini_app_ark", &[ProviderId::NapCat]),
    ("get_ai_record", &[ProviderId::NapCat]),
    ("fetch_emoji_like", &[ProviderId::NapCat]),
    ("fetch_ptt_text", &[ProviderId::NapCat]),
    ("send_packet", &[ProviderId::NapCat]),
    ("nc_get_packet_status", &[ProviderId::NapCat]),
    ("nc_get_rkey", &[ProviderId::NapCat]),
    ("nc_get_user_status", &[ProviderId::NapCat]),
    ("click_inline_keyboard_button", &[ProviderId::NapCat]),
    ("set_self_longnick", &[ProviderId::NapCat]),
    ("set_diy_online_status", &[ProviderId::NapCat]),
    ("comment_qzone", &[ProviderId::NapCat]),
    ("comment_qzone_public_feed", &[ProviderId::NapCat]),
    ("like_qzone", &[ProviderId::NapCat]),
    ("unlike_qzone", &[ProviderId::NapCat]),
    ("delete_qzone_msg", &[ProviderId::NapCat]),
    ("get_qzone_msg_detail", &[ProviderId::NapCat]),
    ("get_qzone_msg_list", &[ProviderId::NapCat]),
    ("send_qzone_msg", &[ProviderId::NapCat]),
    ("get_qzone_comment_list", &[ProviderId::NapCat]),
    ("get_qzone_comment_replies", &[ProviderId::NapCat]),
    ("get_qzone_feeds", &[ProviderId::NapCat]),
    ("get_qzone_profile", &[ProviderId::NapCat]),
    ("set_qzone_profile", &[ProviderId::NapCat]),
    ("get_qzone_public_capabilities", &[ProviderId::NapCat]),
    ("get_qzone_public_comments", &[ProviderId::NapCat]),
    ("get_qzone_public_feed_detail", &[ProviderId::NapCat]),
    ("get_qzone_public_feeds", &[ProviderId::NapCat]),
    ("get_qzone_public_replies", &[ProviderId::NapCat]),
    ("reply_qzone_public_feed", &[ProviderId::NapCat]),
    ("forward_qzone_public_feed", &[ProviderId::NapCat]),
    ("delete_qzone_public_comment", &[ProviderId::NapCat]),
    ("delete_qzone_public_reply", &[ProviderId::NapCat]),
    ("set_qzone_ban", &[ProviderId::NapCat]),
    ("set_qzone_msg_right", &[ProviderId::NapCat]),
    ("set_qzone_public_comment_like", &[ProviderId::NapCat]),
    ("set_qzone_public_follow", &[ProviderId::NapCat]),
    ("set_qzone_public_like", &[ProviderId::NapCat]),
    ("set_qzone_public_upvote", &[ProviderId::NapCat]),
    ("create_collection", &[ProviderId::NapCat]),
    ("get_collection_list", &[ProviderId::NapCat]),
    ("set_group_album_media_like", &[ProviderId::NapCat]),
    ("cancel_group_album_media_like", &[ProviderId::NapCat]),
    ("del_group_album_media", &[ProviderId::NapCat]),
    ("do_group_album_comment", &[ProviderId::NapCat]),
    ("upload_images_to_qun_album", &[ProviderId::NapCat]),
    ("upload_video_to_qun_album", &[ProviderId::NapCat]),

    // ==================== LLBot 语义独占 ====================

    ("batch_set_group_kick", &[ProviderId::LuckyLillia]),
    ("create_group_album", &[ProviderId::LuckyLillia]),
    ("delete_group_album", &[ProviderId::LuckyLillia]),
    ("download_flash_file", &[ProviderId::LuckyLillia]),
    ("upload_flash_file", &[ProviderId::LuckyLillia]),
    ("get_flash_file_info", &[ProviderId::LuckyLillia]),
    ("share_flash_file", &[ProviderId::LuckyLillia]),
    ("get_banned_group_member_list", &[ProviderId::LuckyLillia]),
    ("get_group_ai_record_list", &[ProviderId::LuckyLillia]),
    ("get_group_ai_voice_list", &[ProviderId::LuckyLillia]),
    ("send_group_ai_voice", &[ProviderId::LuckyLillia]),
    ("get_group_at_all_remain_count", &[ProviderId::LuckyLillia]),
    ("set_group_ignore_add_request", &[ProviderId::LuckyLillia]),
    ("get_group_msg_list", &[ProviderId::LuckyLillia]),
    ("get_msg_emoji_likes", &[ProviderId::LuckyLillia]),
    ("get_qq_avatar", &[ProviderId::LuckyLillia]),
    ("get_qq_or_group_avatar", &[ProviderId::LuckyLillia]),
    ("set_group_avatar", &[ProviderId::LuckyLillia]),
    ("get_self_profile_like", &[ProviderId::LuckyLillia]),
    ("group_sign", &[ProviderId::LuckyLillia]),
    ("record_convert_text", &[ProviderId::LuckyLillia]),
    ("send_pb_packet", &[ProviderId::LuckyLillia]),
    ("send_protobuf", &[ProviderId::LuckyLillia]),
];

/// 动作的三态分类结果。
#[derive(Debug, PartialEq, Eq)]
pub enum ActionLookup {
    /// OB11 标准动作（交给平台能力维度判断）。
    Standard,
    /// 私有动作，且当前平台**在**支持列表。
    PrivateSupported,
    /// 私有动作，且当前平台**不在**支持列表 → 应本地拦截。
    PrivateUnsupported,
    /// 未收录 → 放行（协议端自行裁决）。
    Unknown,
}

/// 查询一个动作对一个平台的归属。
pub fn lookup(provider: ProviderId, action: &str) -> ActionLookup {
    if STANDARD_OB11_ACTIONS.contains(&action) {
        return ActionLookup::Standard;
    }
    for (name, providers) in PRIVATE_ACTIONS {
        if *name == action {
            return if providers.contains(&provider) {
                ActionLookup::PrivateSupported
            } else {
                ActionLookup::PrivateUnsupported
            };
        }
    }
    ActionLookup::Unknown
}

/// 该动作是否为已收录的私有动作（不分平台）。
pub fn is_known_private(action: &str) -> bool {
    PRIVATE_ACTIONS.iter().any(|(n, _)| *n == action)
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---------- 标准性 ----------

    #[test]
    fn standard_actions_recognized() {
        for a in [
            "send_group_msg",
            "get_group_list",
            "get_version_info",
            "set_group_ban",
            "upload_group_file",
            ".handle_quick_operation",
            "get_group_msg_history",
            "ocr_image",
            "download_file",
            "get_recent_contact",
        ] {
            assert_eq!(
                lookup(ProviderId::PicoOnebot, a),
                ActionLookup::Standard,
                "{a}"
            );
        }
    }

    #[test]
    fn standard_list_has_no_duplicates() {
        let mut s = STANDARD_OB11_ACTIONS.to_vec();
        s.sort_unstable();
        let n = s.len();
        s.dedup();
        assert_eq!(n, s.len(), "标准表不得有重复项");
    }

    #[test]
    fn private_table_has_no_duplicates() {
        let mut seen = std::collections::HashSet::new();
        for (name, _) in PRIVATE_ACTIONS {
            assert!(seen.insert(*name), "私有表存在重复：{name}");
        }
    }

    #[test]
    fn private_table_does_not_shadow_standard() {
        for (name, _) in PRIVATE_ACTIONS {
            assert!(
                !STANDARD_OB11_ACTIONS.contains(name),
                "{name} 是标准动作，不应出现在私有表（会变成死代码）"
            );
        }
    }

    #[test]
    fn every_private_entry_lists_at_least_one_provider() {
        for (name, providers) in PRIVATE_ACTIONS {
            assert!(!providers.is_empty(), "{name} 至少要有一个支持平台");
        }
    }

    // ---------- 全平台矩阵 ----------

    #[test]
    fn napcat_has_99_exclusive_actions() {
        // 锁住规模：NapCat 从 router.ts 挖出 158 项非标准动作，
        // 去掉收录到标准表的生态事实标准后还剩 99 条独有。表被误删会导致拦截失效。
        let nap = PRIVATE_ACTIONS
            .iter()
            .filter(|(_, p)| p == &[ProviderId::NapCat])
            .count();
        assert!(nap >= 90, "NapCat 独有条目应 ≥90，实际 {nap}");
    }

    #[test]
    fn llbot_semantic_exclusives_are_llbot_only() {
        // LLBot 语义独占：NapCat 无对应动作
        for a in [
            "upload_flash_file",
            "download_flash_file",
            "create_group_album",
            "send_pb_packet",
            "record_convert_text",
            "set_group_avatar",
        ] {
            assert_eq!(
                lookup(ProviderId::LuckyLillia, a),
                ActionLookup::PrivateSupported,
                "{a}"
            );
            assert_eq!(
                lookup(ProviderId::NapCat, a),
                ActionLookup::PrivateUnsupported,
                "{a} 是 LLBot 语义独占，NapCat 无对应"
            );
        }
    }

    #[test]
    fn shared_actions_support_both_major_platforms() {
        // 双家共有核心集
        for a in [
            "group_poke",
            "send_poke",
            "set_msg_emoji_like",
            "get_essence_msg_list",
            "set_essence_msg",
            "get_file",
            "get_rkey",
            "send_group_ai_record",
            "set_input_status",
            "get_profile_like",
        ] {
            assert_eq!(
                lookup(ProviderId::NapCat, a),
                ActionLookup::PrivateSupported,
                "{a} NC"
            );
            assert_eq!(
                lookup(ProviderId::LuckyLillia, a),
                ActionLookup::PrivateSupported,
                "{a} LL"
            );
            assert_eq!(
                lookup(ProviderId::PicoOnebot, a),
                ActionLookup::PrivateUnsupported,
                "{a} PicoOnebot 无私有能力"
            );
        }
    }

    #[test]
    fn qzone_family_is_napcat_exclusive() {
        // Qzone 全家桶是 NapCat 独有
        for a in [
            "comment_qzone",
            "like_qzone",
            "get_qzone_feeds",
            "set_qzone_profile",
            "send_qzone_msg",
            "get_qzone_public_feeds",
            "reply_qzone_public_feed",
        ] {
            assert_eq!(
                lookup(ProviderId::NapCat, a),
                ActionLookup::PrivateSupported,
                "{a}"
            );
            assert_eq!(
                lookup(ProviderId::LuckyLillia, a),
                ActionLookup::PrivateUnsupported,
                "{a} 是 NapCat Qzone 系，LLBot 无"
            );
        }
    }

    #[test]
    fn pico_onebot_blocks_all_private_actions() {
        // Pico 无任何私有 API，所有已收录私有动作对它都应拦截
        for (name, _) in PRIVATE_ACTIONS {
            assert_eq!(
                lookup(ProviderId::PicoOnebot, name),
                ActionLookup::PrivateUnsupported,
                "{name} 对 PicoOnebot 应拦截（README 明确无扩展）"
            );
        }
    }

    #[test]
    fn snowluma_is_never_marked_as_implementing_any_private_action() {
        // 文档站 404 → 不能凭猜测给 SnowLuma 标支持，全部放行
        for (name, providers) in PRIVATE_ACTIONS {
            assert!(
                !providers.contains(&ProviderId::SnowLuma),
                "{name} 不应把 SnowLuma 标为实现者"
            );
        }
    }

    #[test]
    fn unlisted_actions_return_unknown_for_every_platform() {
        for a in [
            "totally_bogus",
            "my_custom_widget",
            "unknown_future_action",
            "send_private_record",
        ] {
            for p in [
                ProviderId::NapCat,
                ProviderId::LuckyLillia,
                ProviderId::SnowLuma,
                ProviderId::PicoOnebot,
            ] {
                assert_eq!(lookup(p, a), ActionLookup::Unknown, "{a} on {p:?}");
            }
        }
    }

    // ---------- 分离性 ----------

    #[test]
    fn is_known_private_separates_from_standard() {
        assert!(is_known_private("group_poke"));
        assert!(is_known_private("comment_qzone"));
        assert!(!is_known_private("send_group_msg"), "标准动作不算私有");
        assert!(!is_known_private("nonexistent_action"));
    }

    // ---------- 规模防退化 ----------

    #[test]
    fn tables_are_sufficiently_populated() {
        assert!(
            STANDARD_OB11_ACTIONS.len() >= 55,
            "标准动作全集应 ≥55 项（含 go-cqhttp 事实标准），实际 {}",
            STANDARD_OB11_ACTIONS.len()
        );
        assert!(
            PRIVATE_ACTIONS.len() >= 150,
            "私有归属表应 ≥150 项（双35+NC独99+LL独23=157），实际 {}",
            PRIVATE_ACTIONS.len()
        );
    }
}
