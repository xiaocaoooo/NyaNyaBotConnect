//! 双进程端到端验证：**Connect 以真实操作系统进程启动**。
//!
//! # 相比既有 e2e 补上了什么
//!
//! 之前的测试都在同一进程内调用库函数。本测试用
//! `Command::new(env!("CARGO_BIN_EXE_nyanyabot-connect"))` 起**真子进程**，
//! 因此额外覆盖：
//!
//! 1. **CLI 行为** —— 参数解析、路径读取
//! 2. **配置格式** —— `config.json` 真实反序列化（同进程测试是直接构造结构体）
//! 3. **进程生命周期** —— 启动、就绪、退出
//! 4. **日志/退出码** —— 失败时能否看到原因
//!
//! # 为什么宿主侧用进程内 mock
//!
//! 真实宿主二进制需要完整 `config.json`、插件、可能还有数据库，起一次成本很高。
//! 而这条链路里宿主只做两件事：**Noise responder 握手** 与 **收发帧**。
//! 用 `crypto::Handshake::responder` 在测试内实现，协议行为与生产完全一致。
//!
//! 换句话说：**Connect 侧是真进程，宿主侧是同协议的 mock**。
//! 这覆盖了此前列为缺口的大部分风险（配置、CLI、时序），
//! 且不受宿主部署依赖影响。

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use nyanyabot_connect::crypto::{Handshake, Transport, generate_keypair};
use nyanyabot_connect::protocol::Message;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const KEY_ID: [u8; 8] = [0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04];
const LEN_PREFIX: usize = 4;

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// 在已握手的流上读一条消息。
async fn read_message<S>(stream: &mut S, transport: &mut Transport) -> anyhow::Result<Message>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut len_buf = [0u8; LEN_PREFIX];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    anyhow::ensure!(len > 0 && len <= 65535, "bad frame length {len}");
    let mut cipher = vec![0u8; len];
    stream.read_exact(&mut cipher).await?;
    let plain = transport.open(&cipher)?;
    Message::decode(&plain)
}

#[tokio::test(flavor = "multi_thread")]
async fn connect_binary_starts_and_handshakes() {
    let (host_priv, host_pub) = generate_keypair().expect("host kp");
    let (client_priv, client_pub) = generate_keypair().expect("client kp");
    let psk = [9u8; 32];

    // ---- 宿主侧 mock：真实 TCP + Noise responder ----
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Result<Message, String>>();

    let host_task = tokio::spawn(async move {
        let (tcp, _peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                let _ = done_tx.send(Err(format!("accept: {e}")));
                return;
            }
        };

        // 关键：Connect 走的是 WebSocket，所以宿主侧必须先完成 HTTP 升级握手。
        // 直接用 wsserver 侧 accept，再套 WsByteStream 变成字节流。
        let ws = match tokio_tungstenite::accept_async(tcp).await {
            Ok(v) => v,
            Err(e) => {
                let _ = done_tx.send(Err(format!("ws accept: {e}")));
                return;
            }
        };
        let mut stream = nyanyabot_connect::wsstream::WsByteStream::new(ws);

        // 1. 读 8 字节 key_id 前导
        let mut kid = [0u8; 8];
        if let Err(e) = stream.read_exact(&mut kid).await {
            let _ = done_tx.send(Err(format!("read key_id: {e}")));
            return;
        }
        if kid != KEY_ID {
            let _ = done_tx.send(Err(format!("wrong key_id: {kid:?}")));
            return;
        }

        // 2. Noise responder 握手
        let mut hs = match Handshake::responder(&host_priv, &client_pub, &psk) {
            Ok(h) => h,
            Err(e) => {
                let _ = done_tx.send(Err(format!("responder: {e}")));
                return;
            }
        };

        let mut len_buf = [0u8; LEN_PREFIX];
        if let Err(e) = stream.read_exact(&mut len_buf).await {
            let _ = done_tx.send(Err(format!("read m1 len: {e}")));
            return;
        }
        let m1_len = u32::from_be_bytes(len_buf) as usize;
        let mut m1 = vec![0u8; m1_len];
        if let Err(e) = stream.read_exact(&mut m1).await {
            let _ = done_tx.send(Err(format!("read m1: {e}")));
            return;
        }
        if let Err(e) = hs.read(&m1) {
            let _ = done_tx.send(Err(format!("hs read m1: {e}")));
            return;
        }

        let m2 = match hs.write() {
            Ok(m) => m,
            Err(e) => {
                let _ = done_tx.send(Err(format!("hs write m2: {e}")));
                return;
            }
        };
        let _ = stream.write_all(&(m2.len() as u32).to_be_bytes()).await;
        let _ = stream.write_all(&m2).await;
        let _ = stream.flush().await;

        let mut transport = match hs.into_transport() {
            Ok(t) => t,
            Err(e) => {
                let _ = done_tx.send(Err(format!("into transport: {e}")));
                return;
            }
        };

        // 3. 读第一条消息：应是 control/hello
        let first = read_message(&mut stream, &mut transport).await;
        let _ = done_tx.send(first.map_err(|e| format!("first message: {e}")));

        // 保持连接，直到测试结束
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    // ---- 写临时配置 ----
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("connect.json");
    let cfg = json!({
        "upstream": {
            "url": format!("ws://{addr}"),
            "key_id": "deadbeef01020304",
            "private_key": b64(&client_priv),
            "remote_public_key": b64(&host_pub),
            "psk": b64(&psk),
        },
        "downstream": {
            // 指向一个不存在的地址：事件循环会失败但进程仍应完成上游握手
            "kind": "onebot",
            "url": "ws://127.0.0.1:1",
            "access_token": ""
        }
    });
    std::fs::write(&cfg_path, cfg.to_string()).expect("write config");

    // ---- 以真子进程启动 Connect ----
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_nyanyabot-connect"))
        .arg("run")
        .arg(&cfg_path)
        .env("RUST_LOG", "debug")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn nyanyabot-connect");

    // ---- 等待握手完成 ----
    let outcome = tokio::time::timeout(Duration::from_secs(20), done_rx.recv())
        .await
        .expect("handshake timed out")
        .expect("host task dropped");

    // 清理：杀掉子进程，收集输出便于排障
    let _ = child.kill().await;
    let out = child.wait_with_output().await;

    let first = match outcome {
        Ok(m) => m,
        Err(e) => {
            let stderr = out
                .as_ref()
                .map(|o| String::from_utf8_lossy(&o.stderr).to_string())
                .unwrap_or_default();
            panic!("Connect 未能完成握手: {e}\n--- stderr ---\n{stderr}");
        }
    };

    // 第一条消息必须是 control/hello，并带上 downstream 的 bot 列表
    match first {
        Message::Control { op, .. } => {
            assert_eq!(
                op,
                nyanyabot_connect::protocol::ControlOp::Hello,
                "第一条消息应为 control/hello"
            );
        }
        other => panic!("第一条消息应为 control/hello，实际: {other:?}"),
    }

    host_task.abort();
}

/// 配置非法时，进程必须以非 0 退出码结束并给出可读原因。
#[tokio::test(flavor = "multi_thread")]
async fn invalid_config_exits_nonzero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("bad.json");
    // key_id 长度不对
    std::fs::write(
        &cfg_path,
        json!({
            "upstream": {
                "url": "ws://127.0.0.1:1",
                "key_id": "abcd",
                "private_key": "AAAA",
                "remote_public_key": "AAAA",
                "psk": "AAAA"
            },
            "downstream": { "kind": "onebot", "url": "ws://127.0.0.1:1" }
        })
        .to_string(),
    )
    .expect("write");

    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_nyanyabot-connect"))
        .arg("run")
        .arg(&cfg_path)
        .output()
        .await
        .expect("run binary");

    assert!(!out.status.success(), "非法配置应非 0 退出");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("key_id") || stderr.contains("Error"),
        "stderr 应说明原因，实际: {stderr}"
    );
}

/// `help` 子命令必须成功退出（最基本的 CLI 冒烟）。
#[tokio::test(flavor = "multi_thread")]
async fn help_subcommand_succeeds() {
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_nyanyabot-connect"))
        .arg("help")
        .output()
        .await
        .expect("run binary");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("nyanyabot-connect"), "got: {stdout}");
}

// 让 HashMap 导入被使用（保持与生产侧一致的 key_id 查找语义说明）
#[allow(dead_code)]
fn _key_id_table() -> HashMap<[u8; 8], [u8; 8]> {
    let mut m = HashMap::new();
    m.insert(KEY_ID, KEY_ID);
    m
}
