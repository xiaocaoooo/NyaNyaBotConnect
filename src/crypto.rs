//! Noise 加密传输层。
//!
//! 对应 `.agents/docs/connect-protocol.md` 第 2 节与 `.agents/docs/decision-log.md` D-004。
//!
//! 握手模式：`Noise_KKpsk0_25519_ChaChaPoly_BLAKE2s`
//!
//! - **1 RTT**，双向认证
//! - 双方静态公钥**全程不上线**（身份隐藏 5/5）
//! - 每个 Connect↔NyaNyaBot 配对持有独立的 32 字节 PSK
//! - 握手前由 initiator 先发 **8 字节明文 `key_id`**，双方据此查
//!   `(对端静态公钥, PSK)`
//!
//! # 为什么 `KKpsk0` 而不是 `XXpsk3`
//!
//! `XXpsk3` 的 PSK 必须在 responder 的 `Builder` 阶段就确定，
//! 服务端无法「先看客户端是谁，再选对应 token」——只能配一个全局共享 token，
//! 单点泄露即全线失守。`KKpsk0` 配合 key_id 前导，才能做到**每对连接独立密钥**。
//!
//! # 安全红线
//!
//! **绝不在断链后自动重放 `call`。** `send_group_msg` 超时时消息可能已经发出去了，
//! 重放会导致重复发消息。宁可让调用方看到一次失败。

use anyhow::{Context, Result, bail};
use snow::{Builder, HandshakeState, TransportState};

/// 静态密钥长度（Curve25519 公钥）。
pub const PUBLIC_KEY_LEN: usize = 32;

/// 静态私钥长度。
pub const PRIVATE_KEY_LEN: usize = 32;

/// 预共享密钥长度。
pub const PSK_LEN: usize = 32;

/// key_id 前导长度。
pub const KEY_ID_LEN: usize = 8;

/// Noise 协议参数串。
///
/// `KK`   —— 双方静态公钥在握手前已知（互相登记）
/// `psk0` —— PSK 混入第一条消息
/// `25519` —— DH 曲线
/// `ChaChaPoly` —— AEAD
/// `BLAKE2s` —— 哈希
const NOISE_PARAMS: &str = "Noise_KKpsk0_25519_ChaChaPoly_BLAKE2s";

/// 握手阶段的封装。
///
/// 持有 `HandshakeState` 直到握手完成，之后转换成 [`Transport`]。
pub struct Handshake {
    state: HandshakeState,
}

impl Handshake {
    /// 以 **initiator** 身份构造（Connect 侧使用）。
    ///
    /// `local_private` 是自己的静态私钥；`remote_public` 是对方（NyaNyaBot）的静态公钥；
    /// `psk` 是这一对连接专属的预共享密钥。
    pub fn initiator(
        local_private: &[u8],
        remote_public: &[u8],
        psk: &[u8],
    ) -> Result<Self> {
        check_len("local_private", local_private, PRIVATE_KEY_LEN)?;
        check_len("remote_public", remote_public, PUBLIC_KEY_LEN)?;
        check_len("psk", psk, PSK_LEN)?;

        let state = Builder::new(NOISE_PARAMS.parse().context("parse noise params")?)
            .local_private_key(local_private)
            .context("local private key")?
            .remote_public_key(remote_public)
            .context("remote public key")?
            .psk(0, psk_array(psk)?)
            .context("psk")?
            .build_initiator()
            .context("build initiator")?;

        Ok(Self { state })
    }

    /// 以 **responder** 身份构造（NyaNyaBot 侧使用）。
    pub fn responder(
        local_private: &[u8],
        remote_public: &[u8],
        psk: &[u8],
    ) -> Result<Self> {
        check_len("local_private", local_private, PRIVATE_KEY_LEN)?;
        check_len("remote_public", remote_public, PUBLIC_KEY_LEN)?;
        check_len("psk", psk, PSK_LEN)?;

        let state = Builder::new(NOISE_PARAMS.parse().context("parse noise params")?)
            .local_private_key(local_private)
            .context("local private key")?
            .remote_public_key(remote_public)
            .context("remote public key")?
            .psk(0, psk_array(psk)?)
            .context("psk")?
            .build_responder()
            .context("build responder")?;

        Ok(Self { state })
    }

    /// 是否已完成握手。
    pub fn is_finished(&self) -> bool {
        self.state.is_handshake_finished()
    }

    /// 写一条握手消息。
    ///
    /// `payload` 是随握手一并传输的应用数据。**`KKpsk0` 的第一条消息里 payload
    /// 是加密的**，可以安全携带元数据；但为保持两侧一致，本实现一律不携带 payload。
    pub fn write(&mut self) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; MAX_NOISE_MESSAGE];
        let n = self
            .state
            .write_message(&[], &mut buf)
            .context("noise write handshake")?;
        buf.truncate(n);
        Ok(buf)
    }

    /// 读一条握手消息。
    pub fn read(&mut self, message: &[u8]) -> Result<()> {
        let mut buf = vec![0u8; MAX_NOISE_MESSAGE];
        self.state
            .read_message(message, &mut buf)
            .context("noise read handshake")?;
        Ok(())
    }

    /// 握手完成后转换成传输态。
    ///
    /// 未完成握手就调用会报错 —— 避免把半握手状态当成加密信道使用。
    pub fn into_transport(self) -> Result<Transport> {
        if !self.state.is_handshake_finished() {
            bail!("noise handshake is not finished yet");
        }
        let state = self
            .state
            .into_transport_mode()
            .context("into transport mode")?;
        Ok(Transport {
            state,
            rekey_after: DEFAULT_REKEY_AFTER,
            sent: 0,
            received: 0,
        })
    }
}

/// Noise 单条消息的最大长度（65535）。
const MAX_NOISE_MESSAGE: usize = 65535;

/// 握手完成后的加密传输态。
///
/// # 顺序约束
///
/// `TransportState` **必须被单个任务独占**。并发调用 `write_message` 会打乱
/// nonce 顺序，导致对端解密失败。多路复用靠消息层的 `id`，不靠多条加密流。
pub struct Transport {
    state: TransportState,
    /// 每 N 条消息自动 rekey 一次；0 表示关闭自动 rekey。
    rekey_after: u64,
    /// 已发送 / 已接收的消息计数，用于驱动 rekey。
    sent: u64,
    received: u64,
}

/// 默认 rekey 间隔：每 100 万条消息轮换一次密钥。
///
/// 这个值决定「密钥磨损」的下限。选 1M 是因为：
/// - 远小于 ChaCha20-Poly1305 的安全上限（同一 key 下 2^38 条量级）
/// - 对常见部署（每天几万条）相当于数月才轮换一次，成本可忽略
pub const DEFAULT_REKEY_AFTER: u64 = 1 << 20;

impl Transport {
    /// 加密一段明文。
    ///
    /// 明文长度不得超过 [`crate::protocol::MAX_PLAINTEXT_FRAME`]（65519）。
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>> {
        if plaintext.len() > crate::protocol::MAX_PLAINTEXT_FRAME {
            bail!(
                "plaintext too large: {} > {}",
                plaintext.len(),
                crate::protocol::MAX_PLAINTEXT_FRAME
            );
        }
        let mut buf = vec![0u8; MAX_NOISE_MESSAGE];
        let n = self.state.write_message(plaintext, &mut buf).context("noise seal")?;
        buf.truncate(n);

        // 计数器驱动的密钥轮换。
        //
        // 关键点：**在第 N 条消息「用旧密钥加密」之后**才轮换。
        // 对端在第 N 条消息「用旧密钥解密」之后也轮换 —— 两端以
        // 消息序号为共同时间轴，因此天然同步，不需要任何握手。
        self.sent += 1;
        if self.rekey_after > 0 && self.sent.is_multiple_of(self.rekey_after) {
            self.state.rekey_outgoing();
        }
        Ok(buf)
    }

    /// 解密一段密文。
    ///
    /// 重放、篡改、PSK 不匹配都会在此返回错误（Noise 内部保证）。
    pub fn open(&mut self, ciphertext: &[u8]) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; MAX_NOISE_MESSAGE];
        let n = self
            .state
            .read_message(ciphertext, &mut buf)
            .context("noise open")?;
        buf.truncate(n);

        // 与 seal 对称：第 N 条消息解密完成后轮换接收密钥。
        // 两端都以「消息序号」为共同时间轴，因此永不脱节。
        self.received += 1;
        if self.rekey_after > 0 && self.received.is_multiple_of(self.rekey_after) {
            self.state.rekey_incoming();
        }
        Ok(buf)
    }

    /// 设置自动 rekey 的消息间隔；`0` 表示关闭。
    ///
    /// 仅供测试与极端场景使用 —— 生产走 [`DEFAULT_REKEY_AFTER`]。
    /// **两端必须设成同一个值**，否则会脱节导致解密失败。
    pub fn set_rekey_after(&mut self, n: u64) {
        self.rekey_after = n;
    }

    /// 手动执行一次双向 rekey。
    ///
    /// # 为什么不在活链路里调用
    ///
    /// 手动 rekey 要求两端在**完全相同的帧边界**切换密钥，否则一侧已换、
    /// 另一侧没换，后续帧必然解密失败。这种「停等」很难在有并发读写时保证，
    /// 所以生产路径用的是**计数器驱动**（[`DEFAULT_REKEY_AFTER`]）：
    /// 两端以消息序号为共同时间轴，天然同步，没有竞态窗口。
    ///
    /// 本方法保留给「链路空闲、两端协调好」的运维场景。
    pub fn rekey(&mut self) {
        self.state.rekey_outgoing();
        self.state.rekey_incoming();
    }

    /// 已发送 / 已接收消息数（调试与监控用）。
    pub fn counters(&self) -> (u64, u64) {
        (self.sent, self.received)
    }

    /// 取得对方的静态公钥（握手后可用）。
    ///
    /// 用于校验「确实是配置里登记的那个对端」。
    pub fn remote_static(&self) -> Option<Vec<u8>> {
        self.state.get_remote_static().map(|k| k.to_vec())
    }
}

/// 生成一对静态密钥。
pub fn generate_keypair() -> Result<(Vec<u8>, Vec<u8>)> {
    let params = NOISE_PARAMS
        .parse()
        .context("parse noise params for keygen")?;
    let keypair = Builder::new(params)
        .generate_keypair()
        .context("generate keypair")?;
    Ok((keypair.private, keypair.public))
}

fn check_len(name: &str, v: &[u8], expected: usize) -> Result<()> {
    if v.len() != expected {
        bail!("{name} must be {expected} bytes, got {}", v.len());
    }
    Ok(())
}

/// `snow` 的 `psk()` 要求 `&[u8; 32]` 而不是 `&[u8]`，这里做一次转换。
///
/// 长度已由 [`check_len`] 保证，所以转换不会失败。
fn psk_array(psk: &[u8]) -> Result<&[u8; PSK_LEN]> {
    check_len("psk", psk, PSK_LEN)?;
    psk.try_into().context("psk must be exactly 32 bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 完整走一遍握手并验证两个方向都能加解密。
    fn established_pair() -> (Transport, Transport) {
        let (init_priv, init_pub) = generate_keypair().expect("keygen initiator");
        let (resp_priv, resp_pub) = generate_keypair().expect("keygen responder");
        let psk = vec![7u8; PSK_LEN];

        let mut initiator =
            Handshake::initiator(&init_priv, &resp_pub, &psk).expect("initiator");
        let mut responder =
            Handshake::responder(&resp_priv, &init_pub, &psk).expect("responder");

        // KKpsk0 是 1 RTT：m1 -> m2
        let m1 = initiator.write().expect("m1");
        responder.read(&m1).expect("responder reads m1");
        let m2 = responder.write().expect("m2");
        initiator.read(&m2).expect("initiator reads m2");

        assert!(initiator.is_finished());
        assert!(responder.is_finished());

        (
            initiator.into_transport().expect("initiator transport"),
            responder.into_transport().expect("responder transport"),
        )
    }

    #[test]
    fn handshake_and_bidirectional_traffic() {
        let (mut a, mut b) = established_pair();

        let plaintext = b"hello from initiator";
        let ct = a.seal(plaintext).expect("seal");
        let pt = b.open(&ct).expect("open");
        assert_eq!(pt, plaintext);

        // 反方向
        let plaintext2 = b"hello from responder";
        let ct2 = b.seal(plaintext2).expect("seal2");
        let pt2 = a.open(&ct2).expect("open2");
        assert_eq!(pt2, plaintext2);
    }

    #[test]
    fn replay_is_rejected() {
        let (mut a, mut b) = established_pair();
        let ct = a.seal(b"once").expect("seal");
        b.open(&ct).expect("first open ok");

        // 同一密文再放一次必须失败：Noise 的 nonce 已递增，且内部有重放保护
        let replayed = b.open(&ct);
        assert!(replayed.is_err(), "replayed frame must be rejected");
    }

    #[test]
    fn wrong_psk_fails_handshake() {
        let (init_priv, init_pub) = generate_keypair().expect("k1");
        let (resp_priv, resp_pub) = generate_keypair().expect("k2");

        let mut initiator =
            Handshake::initiator(&init_priv, &resp_pub, &[1u8; PSK_LEN]).expect("init");
        let mut responder =
            Handshake::responder(&resp_priv, &init_pub, &[2u8; PSK_LEN]).expect("resp");

        let m1 = initiator.write().expect("m1");
        // PSK 不一致，responder 在第一条消息就该失败
        assert!(responder.read(&m1).is_err(), "mismatched PSK must fail");
    }

    #[test]
    fn counter_driven_rekey_keeps_both_sides_in_sync() {
        // 两端设成同一个小阈值，连续收发跨越多个轮换点
        let (mut a, mut b) = established_pair();
        a.set_rekey_after(3);
        b.set_rekey_after(3);

        for i in 0..10u32 {
            let msg = format!("a->b #{i}");
            let ct = a.seal(msg.as_bytes()).expect("seal");
            let pt = b.open(&ct).expect("open must succeed across rekey points");
            assert_eq!(pt, msg.as_bytes(), "第 {i} 条解密结果必须一致");
        }

        // 反向也要能穿过轮换点
        for i in 0..10u32 {
            let msg = format!("b->a #{i}");
            let ct = b.seal(msg.as_bytes()).expect("seal");
            let pt = a.open(&ct).expect("open must succeed across rekey points");
            assert_eq!(pt, msg.as_bytes());
        }

        // 计数器应如实反映
        let (asent, arecv) = a.counters();
        let (bsent, brecv) = b.counters();
        assert_eq!(asent, 10, "A 发了 10 条");
        assert_eq!(arecv, 10, "A 收 10 条");
        assert_eq!(bsent, 10);
        assert_eq!(brecv, 10);
    }

    #[test]
    fn mismatched_rekey_threshold_breaks_decryption() {
        // 负向测试：两端阈值不同 → 某一侧提前换钥匙 → 解密失败。
        // 这条锁住「set_rekey_after 两端必须同值」这个约束。
        let (mut a, mut b) = established_pair();
        a.set_rekey_after(2); // 每 2 条轮换
        b.set_rekey_after(0); // 从不轮换

        // 前 2 条还能通（A 在第 2 条之后才换）
        for i in 0..2u32 {
            let ct = a.seal(format!("m{i}").as_bytes()).expect("seal");
            b.open(&ct).expect("前两条应正常");
        }
        // 第 3 条：A 已换新密钥，B 仍用旧密钥 → 必然失败
        let ct = a.seal(b"m2").expect("seal");
        assert!(
            b.open(&ct).is_err(),
            "阈值不一致时必须解密失败（这正是要求在两端用同一个值的原因）"
        );
    }

    #[test]
    fn zero_threshold_disables_auto_rekey() {
        let (mut a, mut b) = established_pair();
        a.set_rekey_after(0);
        b.set_rekey_after(0);
        for i in 0..5u32 {
            let ct = a.seal(format!("x{i}").as_bytes()).expect("seal");
            b.open(&ct).expect("关闭自动 rekey 后应一直可用");
        }
        // 手动 rekey 仍可用（两端都调）
        a.rekey();
        b.rekey();
        let ct = a.seal(b"after manual").expect("seal");
        assert_eq!(b.open(&ct).expect("open"), b"after manual");
    }

    #[test]
    fn rekey_keeps_link_working() {
        let (mut a, mut b) = established_pair();

        a.rekey();
        b.rekey();

        let ct = a.seal(b"after rekey").expect("seal");
        let pt = b.open(&ct).expect("open");
        assert_eq!(pt, b"after rekey");
    }

    #[test]
    fn oversized_plaintext_is_refused() {
        let (mut a, _b) = established_pair();
        let too_big = vec![0u8; crate::protocol::MAX_PLAINTEXT_FRAME + 1];
        assert!(a.seal(&too_big).is_err());
    }

    #[test]
    fn keypair_lengths_are_correct() {
        let (priv_key, pub_key) = generate_keypair().expect("keygen");
        assert_eq!(priv_key.len(), PRIVATE_KEY_LEN);
        assert_eq!(pub_key.len(), PUBLIC_KEY_LEN);
    }

    #[test]
    fn bad_key_lengths_are_rejected() {
        // 私钥长度不对必须在构造阶段就报错，而不是等到握手失败
        assert!(Handshake::initiator(&[0u8; 5], &[0u8; 32], &[0u8; 32]).is_err());
        assert!(Handshake::initiator(&[0u8; 32], &[0u8; 5], &[0u8; 32]).is_err());
        assert!(Handshake::initiator(&[0u8; 32], &[0u8; 32], &[0u8; 5]).is_err());
    }

    #[test]
    fn into_transport_before_finished_is_refused() {
        let (init_priv, _) = generate_keypair().expect("k1");
        let (_, resp_pub) = generate_keypair().expect("k2");
        let handshake =
            Handshake::initiator(&init_priv, &resp_pub, &[0u8; PSK_LEN]).expect("init");
        // 还没 write/read 过，握手未完成
        assert!(handshake.into_transport().is_err());
    }
}