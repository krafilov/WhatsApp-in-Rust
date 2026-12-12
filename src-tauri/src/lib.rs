use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use qrcodegen::{QrCode, QrCodeEcc};
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, Manager, State};
use tokio::sync::Mutex;
use whatsapp_rust::anyhow;
use whatsapp_rust::async_trait;
use whatsapp_rust::chrono::Utc;
use whatsapp_rust::download::{DownloadParams, MediaType};
use whatsapp_rust::http::{HttpClient, HttpRequest, UreqHttpClient};
use whatsapp_rust::media::{
    self, AudioOptions, DocumentOptions, ImageOptions, VideoOptions,
};
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::prelude::*;
use whatsapp_rust::send::{PinDuration, RevokeType};
use whatsapp_rust::upload::UploadOptions;
use whatsapp_rust::wacore::iq::usync::{
    UsyncAddressingMode, UsyncContext, UsyncMode, UsyncOutcome, UsyncProtocol, UsyncProtocolKind,
    UsyncProtocolResult, UsyncQuery, UsyncUser,
};
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::waproto::whatsapp::device_props::PlatformType;
use whatsapp_rust::InboundDurabilityHook;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionStatus {
    Idle,
    Connecting,
    QrReady,
    PairCodeReady,
    Pairing,
    Connected,
    Disconnected,
    LoggedOut,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountInfo {
    pub phone: String,
    pub push_name: String,
    pub about: String,
    pub jid: String,
    pub lid: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaAttachment {

    pub kind: String,
    pub mimetype: String,
    #[serde(default)]
    pub file_name: Option<String>,
    #[serde(default)]
    pub file_size: Option<u64>,
    #[serde(default)]
    pub duration_secs: Option<u32>,
    #[serde(default)]
    pub direct_path: Option<String>,
    #[serde(default)]
    pub media_key: Option<String>,
    #[serde(default)]
    pub file_sha256: Option<String>,
    #[serde(default)]
    pub file_enc_sha256: Option<String>,
    #[serde(default)]
    pub thumbnail_data_uri: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GhostConfig {

    #[serde(default = "default_true")]
    pub anti_delete: bool,

    #[serde(default = "default_true")]
    pub archive_deleted: bool,

    #[serde(default = "default_true")]
    pub notifications_enabled: bool,

    #[serde(default)]
    pub hide_online: bool,

    #[serde(default)]
    pub hide_read_receipts: bool,

    #[serde(default)]
    pub hide_delivery: bool,
}

fn default_true() -> bool {
    true
}

impl Default for GhostConfig {
    fn default() -> Self {
        Self {
            anti_delete: true,
            archive_deleted: true,
            notifications_enabled: true,
            hide_online: false,
            hide_read_receipts: false,
            hide_delivery: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReactionItem {
    pub emoji: String,
    pub sender: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiMessage {
    pub id: String,
    pub chat_jid: String,
    pub sender: String,
    pub sender_name: String,
    pub from_me: bool,
    pub text: String,
    pub timestamp: i64,
    #[serde(default)]
    pub quoted_sender: Option<String>,
    #[serde(default)]
    pub quoted_text: Option<String>,

    #[serde(default = "default_legacy_status")]
    pub status: u8,
    #[serde(default)]
    pub media: Option<MediaAttachment>,
    #[serde(default)]
    pub reactions: Vec<ReactionItem>,
    #[serde(default)]
    pub starred: bool,
    #[serde(default)]
    pub edited: bool,
    #[serde(default)]
    pub deleted: bool,

    #[serde(default)]
    pub view_once: bool,

    #[serde(default)]
    pub sender_phone: Option<String>,

    #[serde(default)]
    pub revoked_by_peer: bool,
}

fn default_legacy_status() -> u8 {
    1
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageStatusPayload {
    pub chat_jid: String,
    pub id: String,
    pub status: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeletedMessageRecord {
    pub id: String,
    pub chat_jid: String,
    pub chat_name: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub text: String,
    pub timestamp: i64,
    pub deleted_at: i64,
    #[serde(default)]
    pub media: Option<MediaAttachment>,

    #[serde(default)]
    pub content_known: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BroadcastResult {
    pub target: String,
    pub ok: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchHit {
    pub chat_jid: String,
    pub chat_name: String,
    pub msg_id: String,
    pub sender_name: String,
    pub from_me: bool,
    pub text: String,
    pub timestamp: i64,
    pub has_media: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupParticipant {
    pub jid: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct NotifyPayload {
    pub chat_jid: String,
    pub chat_name: String,
    pub sender_name: String,
    pub text: String,
    pub is_group: bool,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct ReceiptTrack {
    delivered: HashSet<String>,
    read: HashSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatSummary {
    pub jid: String,
    pub name: String,
    pub last_message: String,
    pub last_timestamp: i64,
    pub unread_count: u32,
    pub is_group: bool,

    #[serde(default)]
    pub phone: Option<String>,

    #[serde(default)]
    pub last_from_me: bool,

    #[serde(default)]
    pub last_status: u8,
    #[serde(default)]
    pub last_msg_id: Option<String>,

    #[serde(default)]
    pub name_source: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    pub timestamp: i64,
    pub level: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct QrPayload {
    pub svg: String,
    pub raw: String,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PairCodePayload {
    pub code: String,
    pub formatted_code: String,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusPayload {
    pub status: ConnectionStatus,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AppSnapshot {
    pub status: ConnectionStatus,
    pub status_detail: Option<String>,
    pub qr: Option<QrPayload>,
    pub pair_code: Option<PairCodePayload>,
    pub account: Option<AccountInfo>,
    pub chats: Vec<ChatSummary>,
    pub logs: Vec<LogEntry>,
    pub session_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PersistedChatCache {
    chats: HashMap<String, ChatSummary>,
    messages: HashMap<String, Vec<UiMessage>>,
    #[serde(default)]
    receipts: HashMap<String, ReceiptTrack>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct AppSecurity {
    password_hash: Option<String>,
}

struct InnerState {
    bot_handle: Option<BotHandle>,
    client: Option<Arc<Client>>,
    status: ConnectionStatus,
    status_detail: Option<String>,
    qr: Option<QrPayload>,
    pair_code: Option<PairCodePayload>,
    account: Option<AccountInfo>,
    chats: HashMap<String, ChatSummary>,
    messages: HashMap<String, Vec<UiMessage>>,
    avatar_cache: HashMap<String, Option<String>>,
    receipts: HashMap<String, ReceiptTrack>,
    group_sizes: HashMap<String, usize>,

    active_chat: Option<String>,

    push_names: HashMap<String, String>,

    name_resolve_notify: Arc<tokio::sync::Notify>,

    deleted_archive: Vec<DeletedMessageRecord>,
    ghost: GhostConfig,
    logs: Vec<LogEntry>,
    data_dir: PathBuf,
    session_path: PathBuf,
    cache_path: PathBuf,
    ghost_path: PathBuf,
    push_names_path: PathBuf,
    resolver_log_path: PathBuf,
    archive_path: PathBuf,
    security_path: PathBuf,
    avatars_dir: PathBuf,
    media_dir: PathBuf,
    exports_dir: PathBuf,
    http_client: Arc<UreqHttpClient>,
}

impl InnerState {
    fn new(data_dir: PathBuf) -> Self {
        let session_path = data_dir.join("session.db");
        let cache_path = data_dir.join("chat_cache.json");
        let ghost_path = data_dir.join("ghost_config.json");
        let push_names_path = data_dir.join("push_names.json");
        let resolver_log_path = data_dir.join("resolver.log");
        let archive_path = data_dir.join("deleted_archive.json");
        let security_path = data_dir.join("app_security.json");
        let exports_dir = data_dir.join("exports");
        let avatars_dir = data_dir.join("avatars");
        let media_dir = data_dir.join("media");

        let mut persisted = load_chat_cache(&cache_path);
        if normalize_dm_statuses(
            &mut persisted.messages,
            &mut persisted.chats,
            &persisted.receipts,
        ) {
            save_chat_cache_sync(&cache_path, &persisted);
        }
        let ghost = load_ghost_config(&ghost_path);
        let push_names = load_push_names(&push_names_path);
        let deleted_archive = load_deleted_archive(&archive_path);

        Self {
            bot_handle: None,
            client: None,
            status: ConnectionStatus::Idle,
            status_detail: None,
            qr: None,
            pair_code: None,
            account: None,
            chats: persisted.chats,
            messages: persisted.messages,
            avatar_cache: HashMap::new(),
            receipts: persisted.receipts,
            group_sizes: HashMap::new(),
            active_chat: None,
            push_names,
            name_resolve_notify: Arc::new(tokio::sync::Notify::new()),
            ghost,
            logs: Vec::new(),
            data_dir,
            session_path,
            cache_path,
            ghost_path,
            push_names_path,
            resolver_log_path,
            archive_path,
            security_path,
            exports_dir,
            avatars_dir,
            media_dir,
            deleted_archive,
            http_client: Arc::new(UreqHttpClient::new()),
        }
    }

    fn push_log(&mut self, level: &str, message: impl Into<String>) -> LogEntry {
        let entry = LogEntry {
            timestamp: Utc::now().timestamp(),
            level: level.to_string(),
            message: message.into(),
        };
        self.logs.push(entry.clone());
        if self.logs.len() > 200 {
            let overflow = self.logs.len() - 200;
            self.logs.drain(0..overflow);
        }
        entry
    }

    fn sorted_chats(&self) -> Vec<ChatSummary> {
        let mut list: Vec<ChatSummary> = self.chats.values().cloned().collect();
        list.sort_by(|a, b| b.last_timestamp.cmp(&a.last_timestamp));
        list
    }

    fn upsert_message(&mut self, mut msg: UiMessage, chat_name_hint: Option<String>) -> bool {
        let chat_jid = msg.chat_jid.clone();
        let is_group = chat_jid.ends_with("@g.us");

        if msg.from_me
            && let Some(track) = self.receipts.get(&msg.id)
        {
            let computed = if !is_group {
                if !track.read.is_empty() {
                    3
                } else if !track.delivered.is_empty() {
                    2
                } else {
                    1
                }
            } else if let Some(&total) = self.group_sizes.get(&chat_jid)
                && total > 0
            {
                if track.read.len() >= total {
                    3
                } else if track.delivered.len() >= total {
                    2
                } else {
                    1
                }
            } else {
                1
            };
            if computed > msg.status {
                msg.status = computed;
            }
        }

        let entry = self.chats.entry(chat_jid.clone()).or_insert_with(|| {
            let fallback = chat_name_hint
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format_jid_label(&chat_jid));
            ChatSummary {
                jid: chat_jid.clone(),
                name: fallback,
                last_message: String::new(),
                last_timestamp: 0,
                unread_count: 0,
                is_group,
                phone: None,
                last_from_me: false,
                last_status: 0,
                last_msg_id: None,
                name_source: String::new(),
            }
        });

        if let Some(hint) = chat_name_hint
            && !hint.trim().is_empty()
            && entry.name == format_jid_label(&chat_jid)
        {
            entry.name = hint;
            entry.name_source = "push".to_string();
        }

        if msg.from_me && msg.timestamp >= entry.last_timestamp {
            entry.unread_count = 0;
        }

        if msg.timestamp >= entry.last_timestamp {
            let same_last = entry.last_msg_id.as_deref() == Some(msg.id.as_str());
            entry.last_timestamp = msg.timestamp;
            entry.last_message = msg.text.clone();
            entry.last_from_me = msg.from_me;
            entry.last_status = if same_last {
                entry.last_status.max(msg.status)
            } else {
                msg.status
            };
            entry.last_msg_id = Some(msg.id.clone());
        }

        let msg_ts = msg.timestamp;
        let msg_status = msg.status;
        let msg_from_me = msg.from_me;

        let list = self.messages.entry(chat_jid).or_default();
        let inserted = if let Some(existing) = list.iter_mut().find(|existing| existing.id == msg.id)
        {

            if msg.status > existing.status {
                existing.status = msg.status;
            }

            if existing.text.starts_with("[Ожидание расшифровки") && !msg.text.is_empty() {
                existing.text = msg.text;
                existing.media = msg.media;
            }
            false
        } else {
            list.push(msg);
            list.sort_by_key(|m| m.timestamp);
            if list.len() > 400 {
                let overflow = list.len() - 400;
                list.drain(0..overflow);
            }
            true
        };

        if msg_from_me && !is_group && msg_status >= 2 {
            for earlier in list.iter_mut() {
                if earlier.from_me && earlier.timestamp <= msg_ts && earlier.status < msg_status {
                    earlier.status = msg_status;
                }
            }
        }

        inserted
    }

    fn persist_cache_snapshot(&self) -> (PathBuf, PersistedChatCache) {

        let mut receipts_trimmed = self.receipts.clone();
        if receipts_trimmed.len() > 2500 {
            let live_ids: HashSet<&str> = self
                .messages
                .values()
                .flat_map(|list| list.iter().map(|m| m.id.as_str()))
                .collect();
            receipts_trimmed.retain(|k, _| live_ids.contains(k.as_str()));
        }
        (
            self.cache_path.clone(),
            PersistedChatCache {
                chats: self.chats.clone(),
                messages: self.messages.clone(),
                receipts: receipts_trimmed,
            },
        )
    }

    fn snapshot(&self) -> AppSnapshot {
        AppSnapshot {
            status: self.status.clone(),
            status_detail: self.status_detail.clone(),
            qr: self.qr.clone(),
            pair_code: self.pair_code.clone(),
            account: self.account.clone(),
            chats: self.sorted_chats(),
            logs: self.logs.clone(),
            session_path: self.session_path.display().to_string(),
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    inner: Arc<Mutex<InnerState>>,
}

fn load_chat_cache(path: &Path) -> PersistedChatCache {
    let Ok(bytes) = std::fs::read(path) else {
        return PersistedChatCache::default();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn load_ghost_config(path: &Path) -> GhostConfig {
    let Ok(bytes) = std::fs::read(path) else {
        return GhostConfig::default();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn load_push_names(path: &Path) -> HashMap<String, String> {
    let Ok(bytes) = std::fs::read(path) else {
        return HashMap::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn save_push_names_sync(path: &Path, map: &HashMap<String, String>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec(map) {
        let _ = std::fs::write(path, json);
    }
}

fn load_deleted_archive(path: &Path) -> Vec<DeletedMessageRecord> {
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn save_deleted_archive_sync(path: &Path, records: &[DeletedMessageRecord]) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec_pretty(records) {
        let _ = std::fs::write(path, json);
    }
}

fn load_app_security(path: &Path) -> AppSecurity {
    let Ok(bytes) = std::fs::read(path) else {
        return AppSecurity::default();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn save_app_security_sync(path: &Path, security: &AppSecurity) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec(security) {
        let _ = std::fs::write(path, json);
    }
}

fn sha256_hex(input: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let out = hasher.finalize();
    let mut s = String::with_capacity(64);
    for b in out {
        let _ = write!(s, "{b:02x}");
    }
    s
}

const APP_ICON_PNG: &[u8] = include_bytes!("../icons/icon.png");

fn show_native_notification(app: &AppHandle, title: &str, body: &str) {
    let icon_path = std::env::temp_dir().join("wawex_notify_icon.png");
    if !icon_path.exists() {
        let _ = std::fs::write(&icon_path, APP_ICON_PNG);
    }
    let _ = notify_rust::Notification::new()
        .app_id("WAWex")
        .summary(title)
        .body(body)
        .icon(icon_path.to_string_lossy().as_ref())
        .timeout(notify_rust::Timeout::Default)
        .show();
    let _ = app;
}

fn save_ghost_config_sync(path: &Path, cfg: &GhostConfig) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec_pretty(cfg) {
        let _ = std::fs::write(path, json);
    }
}

fn cache_write_lock() -> &'static std::sync::Mutex<()> {
    static LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

fn normalize_dm_statuses(
    messages: &mut HashMap<String, Vec<UiMessage>>,
    chats: &mut HashMap<String, ChatSummary>,
    receipts: &HashMap<String, ReceiptTrack>,
) -> bool {
    let mut changed = false;
    for (chat_jid, list) in messages.iter_mut() {
        let is_group = chat_jid.ends_with("@g.us");

        if !is_group {
            for m in list.iter_mut() {
                if m.from_me
                    && let Some(track) = receipts.get(&m.id)
                {
                    let lvl = if !track.read.is_empty() {
                        3
                    } else if !track.delivered.is_empty() {
                        2
                    } else {
                        1
                    };
                    if lvl > m.status {
                        m.status = lvl;
                        changed = true;
                    }
                }
            }

            let mut max_after: u8 = 0;
            for m in list.iter_mut().rev() {
                if !m.from_me {
                    continue;
                }
                if m.status > max_after {
                    max_after = m.status;
                } else if max_after >= 2 && m.status < max_after {
                    m.status = max_after;
                    changed = true;
                }
            }
        }

        if let Some(chat) = chats.get_mut(chat_jid) {
            if let Some(last_any) = list.last()
                && last_any.from_me
                && chat.unread_count > 0
            {
                chat.unread_count = 0;
                changed = true;
            }
            if let Some(last_out) = list.iter().rev().find(|m| m.from_me)
                && chat.last_from_me
                && chat.last_msg_id.as_deref() == Some(last_out.id.as_str())
                && chat.last_status < last_out.status
            {
                chat.last_status = last_out.status;
                changed = true;
            }
        }
    }
    changed
}

fn save_chat_cache_sync(path: &Path, cache: &PersistedChatCache) {
    let _guard = cache_write_lock().lock();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec(cache) {
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, &json).is_ok() {

            #[cfg(windows)]
            let _ = std::fs::remove_file(path);
            if std::fs::rename(&tmp, path).is_err() {
                let _ = std::fs::write(path, &json);
                let _ = std::fs::remove_file(&tmp);
            }
        } else {
            let _ = std::fs::write(path, &json);
        }
    }
}

fn spawn_persist_cache(path: PathBuf, cache: PersistedChatCache) {
    tokio::task::spawn_blocking(move || {
        save_chat_cache_sync(&path, &cache);
    });
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn base64_decode(input: &str) -> Result<Vec<u8>, String> {
    let clean = input.split(',').next_back().unwrap_or(input);
    let mut out = Vec::with_capacity(clean.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;
    for b in clean.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' | b'\r' | b'\n' | b' ' | b'\t' => continue,
            _ => return Err("Некорректные base64 данные изображения".to_string()),
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Ok(out)
}

fn bytes_to_image_data_uri(bytes: &[u8]) -> String {
    let mime = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if bytes.starts_with(b"RIFF") && bytes.len() > 12 && &bytes[8..12] == b"WEBP" {
        "image/webp"
    } else {
        "image/jpeg"
    };
    format!("data:{mime};base64,{}", base64_encode(bytes))
}

fn sanitize_avatar_filename(jid: &str) -> String {
    let mut safe = String::with_capacity(jid.len() + 4);
    for ch in jid.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == '.' {
            safe.push(ch);
        } else {
            safe.push('_');
        }
    }
    safe.push_str(".img");
    safe
}

fn qr_to_svg(data: &str) -> Result<String, String> {
    let qr = QrCode::encode_text(data, QrCodeEcc::Medium)
        .map_err(|e| format!("QR encode error: {e:?}"))?;
    let border: i32 = 2;
    let size = qr.size();
    let dim = size + border * 2;
    let mut path = String::with_capacity((size * size) as usize * 8);
    for y in 0..size {
        for x in 0..size {
            if qr.get_module(x, y) {
                let _ = write!(path, "M{},{}h1v1h-1z", x + border, y + border);
            }
        }
    }
    Ok(format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {dim} {dim}" shape-rendering="crispEdges"><rect width="100%" height="100%" fill="#ffffff"/><path d="{path}" fill="#111b21"/></svg>"##
    ))
}

fn format_pair_code(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_uppercase();
    if clean.len() == 8 {
        format!("{}-{}", &clean[0..4], &clean[4..8])
    } else {
        clean
    }
}

fn sanitize_phone_number(input: &str) -> Result<String, String> {
    let digits: String = input.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() < 7 || digits.len() > 15 {
        return Err(
            "Введите корректный номер телефона с кодом страны (от 7 до 15 цифр, например: 79991234567)"
                .to_string(),
        );
    }
    Ok(digits)
}

fn format_jid_label(jid: &str) -> String {
    let user = jid.split('@').next().unwrap_or(jid);
    let base = user.split(':').next().unwrap_or(user);
    if base.chars().all(|c| c.is_ascii_digit()) && base.len() >= 7 {
        format!("+{base}")
    } else {
        base.to_string()
    }
}

fn format_quote_label(
    participant_jid: &str,
    chat_user: &str,
    is_group: bool,
    chat_name: Option<&str>,
    sender_push: Option<&str>,
) -> String {
    let user = participant_jid
        .split('@')
        .next()
        .unwrap_or(participant_jid)
        .split(':')
        .next()
        .unwrap_or("");

    if !is_group && !chat_user.is_empty() && user == chat_user {
        if let Some(n) = chat_name.filter(|s| !s.trim().is_empty()) {
            return n.to_string();
        }
    }

    if let Some(p) = sender_push.filter(|s| !s.trim().is_empty()) {
        return p.to_string();
    }
    format_phone_display(user)
}

fn unwrap_message_wrappers<'a>(msg: &'a wa::Message, view_once: &mut bool, depth: u32) -> &'a wa::Message {
    if depth > 8 {
        return msg;
    }
    if let Some(dsm) = msg.device_sent_message.as_option()
        && let Some(inner) = dsm.message.as_option()
    {
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    if let Some(w) = msg
        .view_once_message
        .as_option()
        .or_else(|| msg.view_once_message_v2.as_option())
        .or_else(|| msg.view_once_message_v2_extension.as_option())
        && let Some(inner) = w.message.as_option()
    {
        *view_once = true;
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    if let Some(w) = msg.ephemeral_message.as_option()
        && let Some(inner) = w.message.as_option()
    {
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    if let Some(w) = msg.document_with_caption_message.as_option()
        && let Some(inner) = w.message.as_option()
    {
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    if let Some(w) = msg.edited_message.as_option()
        && let Some(inner) = w.message.as_option()
    {
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    if let Some(w) = msg.group_mentioned_message.as_option()
        && let Some(inner) = w.message.as_option()
    {
        return unwrap_message_wrappers(inner, view_once, depth + 1);
    }
    msg
}

fn extract_message_text(msg: &wa::Message) -> Option<String> {
    let mut view_once = false;
    let unwrapped = unwrap_message_wrappers(msg, &mut view_once, 0);
    if let Some(text) = unwrapped.text_content()
        && !text.trim().is_empty()
    {
        return Some(text.to_string());
    }
    if let Some(caption) = unwrapped.get_caption()
        && !caption.trim().is_empty()
    {
        return Some(format!("[Медиа] {caption}"));
    }
    let base = unwrapped.get_base_message();
    if base.image_message.is_set() {
        return Some("[Изображение]".to_string());
    }
    if base.video_message.is_set() {
        return Some("[Видео]".to_string());
    }
    if base.ptv_message.is_set() {
        return Some("[Видеосообщение]".to_string());
    }
    if base.audio_message.is_set() {
        return Some("[Голосовое / Аудио]".to_string());
    }
    if base.document_message.is_set() {
        return Some("[Документ]".to_string());
    }
    if base.sticker_message.is_set() {
        return Some("[Стикер]".to_string());
    }
    if base.album_message.is_set() {
        return Some("[Альбом]".to_string());
    }
    if base.event_message.is_set() {
        return Some("[Событие]".to_string());
    }
    if base.location_message.is_set() || base.live_location_message.is_set() {
        return Some("[Геолокация]".to_string());
    }
    if base.contact_message.is_set() || base.contacts_array_message.is_set() {
        return Some("[Контакт]".to_string());
    }
    if base.poll_creation_message.is_set()
        || base.poll_creation_message_v2.is_set()
        || base.poll_creation_message_v3.is_set()
    {
        return Some("[Опрос]".to_string());
    }
    if let Some(reaction) = base.reaction_message.as_option() {
        let emoji = reaction.text.as_deref().unwrap_or("");
        if !emoji.is_empty() {
            return Some(format!("[Реакция: {emoji}]"));
        }
    }
    None
}

fn extract_media_attachment(msg: &wa::Message) -> Option<MediaAttachment> {
    let mut view_once_unused = false;
    let unwrapped = unwrap_message_wrappers(msg, &mut view_once_unused, 0);
    let base = unwrapped.get_base_message();
    if let Some(im) = base.image_message.as_option() {
        let thumb = im
            .jpeg_thumbnail
            .as_deref()
            .filter(|b| !b.is_empty())
            .map(bytes_to_image_data_uri);
        return Some(MediaAttachment {
            kind: "image".to_string(),
            mimetype: im
                .mimetype
                .clone()
                .unwrap_or_else(|| "image/jpeg".to_string()),
            file_name: None,
            file_size: im.file_length,
            duration_secs: None,
            direct_path: im.direct_path.clone(),
            media_key: im.media_key.as_deref().map(base64_encode),
            file_sha256: im.file_sha256.as_deref().map(base64_encode),
            file_enc_sha256: im.file_enc_sha256.as_deref().map(base64_encode),
            thumbnail_data_uri: thumb,
        });
    }
    if let Some(vm) = base
        .video_message
        .as_option()
        .or_else(|| base.ptv_message.as_option())
    {
        let thumb = vm
            .jpeg_thumbnail
            .as_deref()
            .filter(|b| !b.is_empty())
            .map(bytes_to_image_data_uri);
        return Some(MediaAttachment {
            kind: "video".to_string(),
            mimetype: vm
                .mimetype
                .clone()
                .unwrap_or_else(|| "video/mp4".to_string()),
            file_name: None,
            file_size: vm.file_length,
            duration_secs: vm.seconds,
            direct_path: vm.direct_path.clone(),
            media_key: vm.media_key.as_deref().map(base64_encode),
            file_sha256: vm.file_sha256.as_deref().map(base64_encode),
            file_enc_sha256: vm.file_enc_sha256.as_deref().map(base64_encode),
            thumbnail_data_uri: thumb,
        });
    }
    if let Some(am) = base.audio_message.as_option() {
        let is_voice = am.ptt.unwrap_or(false);
        return Some(MediaAttachment {
            kind: if is_voice { "voice" } else { "audio" }.to_string(),
            mimetype: am
                .mimetype
                .clone()
                .unwrap_or_else(|| "audio/ogg; codecs=opus".to_string()),
            file_name: None,
            file_size: am.file_length,
            duration_secs: am.seconds,
            direct_path: am.direct_path.clone(),
            media_key: am.media_key.as_deref().map(base64_encode),
            file_sha256: am.file_sha256.as_deref().map(base64_encode),
            file_enc_sha256: am.file_enc_sha256.as_deref().map(base64_encode),
            thumbnail_data_uri: None,
        });
    }
    if let Some(dm) = base.document_message.as_option() {
        let thumb = dm
            .jpeg_thumbnail
            .as_deref()
            .filter(|b| !b.is_empty())
            .map(bytes_to_image_data_uri);
        return Some(MediaAttachment {
            kind: "document".to_string(),
            mimetype: dm
                .mimetype
                .clone()
                .unwrap_or_else(|| "application/octet-stream".to_string()),
            file_name: dm.file_name.clone().or_else(|| dm.title.clone()),
            file_size: dm.file_length,
            duration_secs: None,
            direct_path: dm.direct_path.clone(),
            media_key: dm.media_key.as_deref().map(base64_encode),
            file_sha256: dm.file_sha256.as_deref().map(base64_encode),
            file_enc_sha256: dm.file_enc_sha256.as_deref().map(base64_encode),
            thumbnail_data_uri: thumb,
        });
    }
    if let Some(sm) = base.sticker_message.as_option() {
        return Some(MediaAttachment {
            kind: "sticker".to_string(),
            mimetype: sm
                .mimetype
                .clone()
                .unwrap_or_else(|| "image/webp".to_string()),
            file_name: None,
            file_size: sm.file_length,
            duration_secs: None,
            direct_path: sm.direct_path.clone(),
            media_key: sm.media_key.as_deref().map(base64_encode),
            file_sha256: sm.file_sha256.as_deref().map(base64_encode),
            file_enc_sha256: sm.file_enc_sha256.as_deref().map(base64_encode),
            thumbnail_data_uri: None,
        });
    }
    None
}

fn extract_quote(msg: &wa::Message) -> (Option<String>, Option<String>) {
    let mut view_once_unused = false;
    let unwrapped = unwrap_message_wrappers(msg, &mut view_once_unused, 0);
    let base = unwrapped.get_base_message();
    let ctx = base
        .extended_text_message
        .as_option()
        .and_then(|m| m.context_info.as_option())
        .or_else(|| base.image_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.video_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.audio_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.document_message.as_option().and_then(|m| m.context_info.as_option()))
        .or_else(|| base.sticker_message.as_option().and_then(|m| m.context_info.as_option()));
    let Some(ctx) = ctx else {
        return (None, None);
    };
    let Some(quoted_msg) = ctx.quoted_message.as_option() else {
        return (None, None);
    };
    let q_text = extract_message_text(quoted_msg);

    let q_sender = ctx.participant.clone();
    (q_sender, q_text)
}

fn name_is_fallback_label(name: &str, jid: &str) -> bool {
    let n = name.trim();
    n.is_empty()
        || n == format_jid_label(jid)
        || n.chars().all(|c| c.is_ascii_digit() || c == '+' || c == ' ' || c == '-')
}

fn format_phone_display(digits: &str) -> String {
    let d: String = digits.chars().filter(|c| c.is_ascii_digit()).collect();
    if d.len() == 11 && (d.starts_with('7') || d.starts_with('8')) {
        format!("+7 {} {}-{}-{}", &d[1..4], &d[4..7], &d[7..9], &d[9..11])
    } else {
        format!("+{d}")
    }
}

struct UsernameHit {
    queried_user: String,
    pn_user: Option<String>,
    username: Option<String>,
}

async fn fetch_usernames(client: &Arc<Client>, jids: &[Jid]) -> Vec<UsernameHit> {
    let mut out = Vec::new();
    for chunk in jids.chunks(30) {
        let users: Vec<UsyncUser> = chunk
            .iter()
            .map(|j| UsyncUser::from_jid(j.to_non_ad()))
            .collect();
        let query = match UsyncQuery::new(
            UsyncMode::Query,
            UsyncContext::Interactive,
            vec![UsyncProtocol::Username],
            users,
        ) {
            Ok(q) => q,
            Err(_) => continue,
        };
        if let Ok(resp) = client.query_usync(query).await {
            for user in resp.users {
                let Some(found) = user.pn_jid.as_ref().or(user.id.as_ref()) else {
                    continue;
                };
                let username = match user.protocol(UsyncProtocolKind::Username) {
                    Some(UsyncProtocolResult::Username(UsyncOutcome::Value(Some(name)))) => {
                        let name = name.trim().to_string();
                        if name.is_empty() {
                            None
                        } else {
                            Some(name)
                        }
                    }
                    _ => None,
                };
                out.push(UsernameHit {
                    queried_user: found.user.to_string(),
                    pn_user: user.pn_jid.as_ref().map(|p| p.user.to_string()),
                    username,
                });
            }
        }
    }
    out
}

struct LidContactInfo {
    lid_user: String,
    phone: Option<String>,
    username: Option<String>,
}

fn append_resolver_log(path: &Path, msg: &str) {
    let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    else {
        return;
    };
    use std::io::Write as _;

    if let Ok(meta) = f.metadata()
        && meta.len() > 256 * 1024
    {
        drop(f);
        let _ = std::fs::write(path, b"");
        if let Ok(mut f2) = std::fs::OpenOptions::new().append(true).open(path) {
            let _ = writeln!(f2, "[{}] {}", Utc::now().format("%H:%M:%S"), msg);
        }
        return;
    }
    let _ = writeln!(f, "[{}] {}", Utc::now().format("%H:%M:%S"), msg);
}

async fn fetch_lid_contact_info(
    client: &Arc<Client>,
    lid_jids: &[Jid],
    diag: &Path,
) -> Vec<LidContactInfo> {
    let mut out = Vec::new();
    for chunk in lid_jids.chunks(30) {
        let users: Vec<UsyncUser> = chunk
            .iter()
            .map(|j| UsyncUser::from_jid(j.to_non_ad()))
            .collect();
        let query = match UsyncQuery::new(
            UsyncMode::Query,
            UsyncContext::Interactive,
            vec![UsyncProtocol::Contact {
                addressing_mode: UsyncAddressingMode::Lid,
            }],
            users,
        ) {
            Ok(q) => q,
            Err(e) => {
                append_resolver_log(diag, &format!("contact query build err: {e:?}"));
                continue;
            }
        };
        match client.query_usync(query).await {
            Ok(resp) => {
                for user in resp.users {
                    let Some(jid) = user.id.as_ref() else {
                        continue;
                    };
                    let info = match user.protocol(UsyncProtocolKind::Contact) {
                        Some(UsyncProtocolResult::Contact(UsyncOutcome::Value(c))) => {
                            let phone = c
                                .content
                                .as_ref()
                                .map(|s| s.trim().trim_start_matches('+').to_string())
                                .filter(|s| s.len() >= 7 && s.chars().all(|ch| ch.is_ascii_digit()));
                            let username = c
                                .username
                                .as_ref()
                                .map(|u| u.trim().trim_start_matches('@').to_string())
                                .filter(|s| !s.is_empty());
                            LidContactInfo {
                                lid_user: jid.user.to_string(),
                                phone,
                                username,
                            }
                        }
                        Some(UsyncProtocolResult::Contact(UsyncOutcome::Error(e))) => {
                            append_resolver_log(
                                diag,
                                &format!(
                                    "contact {} err: code={:?} text={:?}",
                                    jid.user,
                                    e.code,
                                    e.text
                                ),
                            );
                            continue;
                        }
                        _ => continue,
                    };
                    out.push(info);
                }
            }
            Err(e) => {
                append_resolver_log(diag, &format!("contact query err: {e}"));
            }
        }
    }
    out
}

async fn resolve_chat_names_once(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    client: &Arc<Client>,
) {
    if !client.is_logged_in() {
        return;
    }

    struct NameTarget {
        chat_jid: String,
        jid: Jid,
        is_group: bool,
        name: String,
        name_source: String,
        push_name: Option<String>,
    }

    let targets: Vec<NameTarget> = {
        let guard = state.lock().await;
        guard
            .chats
            .values()
            .filter_map(|c| {
                let jid = c.jid.parse::<Jid>().ok()?;
                let is_group = c.is_group || c.jid.ends_with("@g.us");
                if is_group {
                    name_is_fallback_label(&c.name, &c.jid).then(|| NameTarget {
                        chat_jid: c.jid.clone(),
                        jid,
                        is_group: true,
                        name: c.name.clone(),
                        name_source: String::new(),
                        push_name: None,
                    })
                } else {
                    let push = guard.push_names.get(&c.jid).cloned();
                    let name_is_push = push.as_ref().map(|p| c.name == *p).unwrap_or(false);

                    let keep_current = !name_is_fallback_label(&c.name, &c.jid)
                        && !name_is_push
                        && c.name_source == "history";
                    (!keep_current || c.phone.is_none()).then(|| NameTarget {
                        chat_jid: c.jid.clone(),
                        jid,
                        is_group: false,
                        name: c.name.clone(),
                        name_source: c.name_source.clone(),
                        push_name: push,
                    })
                }
            })
            .collect()
    };
    if targets.is_empty() {
        return;
    }

    let diag = { state.lock().await.resolver_log_path.clone() };
    append_resolver_log(&diag, &format!("проход: целей {}", targets.len()));

    struct NameUpdate {
        chat_jid: String,
        name: Option<String>,
        phone: Option<String>,
        is_group: Option<bool>,
        name_source: Option<String>,
    }

    let mut updates: Vec<NameUpdate> = Vec::new();

    for t in targets.iter().filter(|t| t.is_group) {
        if let Ok(meta) = client.groups().get_metadata(&t.jid).await {
            let subject = meta.subject.trim().to_string();
            if !subject.is_empty() && subject != t.name {
                updates.push(NameUpdate {
                    chat_jid: t.chat_jid.clone(),
                    name: Some(subject),
                    phone: None,
                    is_group: None,
                    name_source: Some("resolved".to_string()),
                });
            }
        }
    }

    let mut pn_by_chat: HashMap<String, String> = HashMap::new();
    let mut lid_without_pn: Vec<&NameTarget> = Vec::new();
    for t in targets.iter().filter(|t| !t.is_group) {
        if t.jid.is_pn() {
            pn_by_chat.insert(t.chat_jid.clone(), t.jid.user.to_string());
        } else if t.jid.is_lid() {
            match client
                .get_lid_pn_entry(&t.jid)
                .await
                .ok()
                .flatten()
                .map(|e| e.phone_number.to_string())
            {
                Some(pn) => {
                    pn_by_chat.insert(t.chat_jid.clone(), pn);
                }
                None => lid_without_pn.push(t),
            }
        }
    }

    let mut lid_usernames: HashMap<String, String> = HashMap::new();
    if !lid_without_pn.is_empty() {
        append_resolver_log(
            &diag,
            &format!(
                "lids без PN: {}",
                lid_without_pn
                    .iter()
                    .map(|t| t.jid.user.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
        let probe_jids: Vec<Jid> = lid_without_pn.iter().map(|t| t.jid.to_non_ad()).collect();
        match client.contacts().is_on_whatsapp(&probe_jids).await {
            Ok(results) => {
                for r in results {
                    append_resolver_log(
                        &diag,
                        &format!(
                            "is_on_whatsapp {}: registered={} pn={:?}",
                            r.jid.user,
                            r.is_registered,
                            r.pn_jid.as_ref().map(|p| p.user.to_string())
                        ),
                    );
                    let lid_user = r.jid.user.to_string();
                    if let Some(pn) = r.pn_jid.as_ref().map(|p| p.user.to_string())
                        && let Some(target) = lid_without_pn
                            .iter()
                            .find(|t| t.jid.user.to_string() == lid_user)
                    {
                        pn_by_chat.insert(target.chat_jid.clone(), pn.clone());
                        let _ = client
                            .add_lid_pn_mapping(
                                &lid_user,
                                &pn,
                                whatsapp_rust::lid_pn_cache::LearningSource::Usync,
                            )
                            .await;
                    }
                }
            }
            Err(e) => append_resolver_log(&diag, &format!("is_on_whatsapp err: {e}")),
        }
        let unresolved: Vec<Jid> = lid_without_pn
            .iter()
            .filter(|t| !pn_by_chat.contains_key(&t.chat_jid))
            .map(|t| t.jid.to_non_ad())
            .collect();
        if !unresolved.is_empty() {
            let infos = fetch_lid_contact_info(client, &unresolved, &diag).await;
            for info in infos {
                if let Some(pn) = info.phone
                    && let Some(target) = lid_without_pn
                        .iter()
                        .find(|t| t.jid.user.to_string() == info.lid_user)
                {
                    pn_by_chat.insert(target.chat_jid.clone(), pn.clone());
                    let _ = client
                        .add_lid_pn_mapping(
                            &info.lid_user,
                            &pn,
                            whatsapp_rust::lid_pn_cache::LearningSource::Usync,
                        )
                        .await;
                }
                if let Some(u) = info.username {
                    lid_usernames.insert(info.lid_user.clone(), u);
                }
            }
        }
        for t in &lid_without_pn {
            if !pn_by_chat.contains_key(&t.chat_jid)
                && let Ok(meta) = client.groups().get_metadata(&t.jid).await
            {
                let subject = meta.subject.trim().to_string();
                if !subject.is_empty() {
                    append_resolver_log(&diag, &format!("lid-группа {}: {}", t.jid.user, subject));
                    updates.push(NameUpdate {
                        chat_jid: t.chat_jid.clone(),
                        name: Some(subject),
                        phone: None,
                        is_group: Some(true),
                        name_source: Some("resolved".to_string()),
                    });
                }
            }
        }
    }

    let mut query_jids: Vec<Jid> = Vec::new();
    for t in targets.iter().filter(|t| !t.is_group) {
        if let Some(pn) = pn_by_chat.get(&t.chat_jid) {
            query_jids.push(Jid::pn(pn));
        } else if t.jid.is_lid() || t.jid.is_pn() {
            query_jids.push(t.jid.to_non_ad());
        }
    }
    query_jids.sort_by(|a, b| a.user.to_string().cmp(&b.user.to_string()));
    query_jids.dedup_by(|a, b| a.user == b.user);
    let hits = fetch_usernames(client, &query_jids).await;
    for h in &hits {
        append_resolver_log(
            &diag,
            &format!(
                "username {}: pn={:?} username={:?}",
                h.queried_user, h.pn_user, h.username
            ),
        );
    }

    for t in targets.iter().filter(|t| !t.is_group) {
        let queried_user = match pn_by_chat.get(&t.chat_jid) {
            Some(pn) => pn.clone(),
            None => t.jid.user.to_string(),
        };
        let hit = hits.iter().find(|h| h.queried_user == queried_user);

        if let Some(hit) = hit
            && let Some(pn) = hit.pn_user.clone()
            && !pn_by_chat.contains_key(&t.chat_jid)
        {
            pn_by_chat.insert(t.chat_jid.clone(), pn);
        }

        let username = hit
            .and_then(|h| h.username.clone())
            .or_else(|| lid_usernames.get(&queried_user).cloned())
            .map(|u| if u.starts_with('@') { u } else { format!("@{u}") });
        let phone_display = pn_by_chat.get(&t.chat_jid).map(|pn| format_phone_display(pn));

        let keep_current = !name_is_fallback_label(&t.name, &t.chat_jid)
            && t.name_source == "history"
            && !t.push_name.as_ref().map(|p| t.name == *p).unwrap_or(false);
        let new_name = if keep_current {
            None
        } else {

            match username {
                Some(u) => Some(u),
                None => phone_display.clone(),
            }
        };
        let name_source = new_name.as_ref().map(|_| "resolved".to_string());
        updates.push(NameUpdate {
            chat_jid: t.chat_jid.clone(),
            name: new_name,
            phone: phone_display,
            is_group: None,
            name_source,
        });
    }

    let (chats_out, persist) = {
        let mut guard = state.lock().await;
        let mut changed = false;
        for u in updates {
            let Some(c) = guard.chats.get_mut(&u.chat_jid) else {
                continue;
            };
            if let Some(n) = u.name
                && !n.trim().is_empty()
                && n != c.name
            {
                c.name = n;
                if let Some(src) = u.name_source {
                    c.name_source = src;
                }
                changed = true;
            }
            if let Some(p) = u.phone
                && c.phone.as_deref() != Some(p.as_str())
            {
                c.phone = Some(p);
                changed = true;
            }
            if let Some(ig) = u.is_group
                && c.is_group != ig
            {
                c.is_group = ig;
                changed = true;
            }
        }
        if changed {
            (Some(guard.sorted_chats()), Some(guard.persist_cache_snapshot()))
        } else {
            (None, None)
        }
    };

    if let Some(chats) = chats_out {
        let _ = app.emit("wa:chats-updated", chats);
    }
    if let Some((path, cache)) = persist {
        spawn_persist_cache(path, cache);
    }
}

async fn emit_log(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    level: &str,
    msg: impl Into<String>,
) {
    let entry = {
        let mut guard = state.lock().await;
        guard.push_log(level, msg)
    };
    match level {
        "error" => log::error!("{}", entry.message),
        "warn" => log::warn!("{}", entry.message),
        _ => log::info!("{}", entry.message),
    }
    let _ = app.emit("wa:log", entry);
}

async fn set_status(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    status: ConnectionStatus,
    detail: Option<String>,
) {
    {
        let mut guard = state.lock().await;
        guard.status = status.clone();
        guard.status_detail = detail.clone();
    }
    let _ = app.emit("wa:status", StatusPayload { status, detail });
}

fn build_account_info(client: &Client, existing_about: Option<String>) -> Option<AccountInfo> {
    let pn = client.pn();
    let lid = client.lid().map(|j| j.to_non_ad().to_string());
    let push_name = client.push_name();
    pn.map(|jid| {
        let non_ad = jid.to_non_ad();
        let jid_str = non_ad.to_string();
        AccountInfo {
            phone: format_jid_label(&jid_str),
            push_name: if push_name.trim().is_empty() {
                format_jid_label(&jid_str)
            } else {
                push_name
            },
            about: existing_about.unwrap_or_default(),
            jid: jid_str,
            lid,
        }
    })
}

async fn fetch_own_about(client: &Client) -> Option<String> {
    let pn = client.pn()?.to_non_ad();
    let map = client.contacts().get_user_info(&[pn.clone()]).await.ok()?;
    map.get(&pn).and_then(|u| u.status.clone())
}

struct GhostDurabilityHook {
    app: AppHandle,
    state: Arc<Mutex<InnerState>>,
}

#[async_trait]
impl InboundDurabilityHook for GhostDurabilityHook {
    async fn on_messages(
        &self,
        _client: Arc<Client>,
        batch: &[InboundMessage],
    ) -> anyhow::Result<()> {
        let suppress = { self.state.lock().await.ghost.hide_delivery };
        if suppress {

            process_inbound_messages(&self.app, &self.state, batch).await;
            return Err(anyhow::anyhow!("ghost_mode_suppress_delivery"));
        }
        Ok(())
    }
}

async fn process_inbound_messages(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    messages: &[InboundMessage],
) {
    let mut emitted_any = false;
    let mut updated_msgs: Vec<UiMessage> = Vec::new();

    let mut auto_read: Vec<(String, String)> = Vec::new();

    let mut notify_payload: Option<NotifyPayload> = None;

    let mut pending_lid_senders: Vec<String> = Vec::new();
    let persist_data = {
        let mut guard = state.lock().await;
        let anti_delete = guard.ghost.anti_delete;
        for inbound in messages {
            let chat_jid = inbound.info.source.chat.to_string();
            if chat_jid == "status@broadcast" {
                continue;
            }

            let base_msg = inbound.message.get_base_message();

            if let Some(pm) = base_msg.protocol_message.as_option() {
                if pm.r#type.map(|t| t as i32) == Some(0) {
                    if let Some(target_id) = pm.key.as_option().and_then(|k| k.id.as_deref()) {
                        let found = guard
                            .messages
                            .get_mut(&chat_jid)
                            .and_then(|list| list.iter_mut().find(|m| m.id == target_id))
                            .map(|target| {
                                if anti_delete {
                                    target.revoked_by_peer = true;
                                } else {
                                    target.text = "Данное сообщение удалено".to_string();
                                    target.media = None;
                                    target.reactions.clear();
                                    target.deleted = true;
                                }
                                target.clone()
                            });
                        if let Some(target) = found.clone() {
                            updated_msgs.push(target);
                            emitted_any = true;
                        }

                        if guard.ghost.archive_deleted {
                            let chat_name = guard
                                .chats
                                .get(&chat_jid)
                                .map(|c| c.name.clone())
                                .unwrap_or_else(|| format_jid_label(&chat_jid));
                            let sender_jid = inbound.info.source.sender.to_non_ad().to_string();
                            let revoker_name = if inbound.info.source.is_from_me {
                                "Вы".to_string()
                            } else if !inbound.info.push_name.trim().is_empty() {
                                inbound.info.push_name.clone()
                            } else {
                                format_jid_label(&sender_jid)
                            };
                            let record = match &found {
                                Some(t) => DeletedMessageRecord {
                                    id: target_id.to_string(),
                                    chat_jid: chat_jid.clone(),
                                    chat_name,
                                    sender_jid: t.sender.clone(),
                                    sender_name: if t.from_me {
                                        "Вы".to_string()
                                    } else {
                                        revoker_name
                                    },
                                    text: t.text.clone(),
                                    timestamp: t.timestamp,
                                    deleted_at: Utc::now().timestamp(),
                                    media: t.media.clone(),
                                    content_known: true,
                                },
                                None => DeletedMessageRecord {
                                    id: target_id.to_string(),
                                    chat_jid: chat_jid.clone(),
                                    chat_name,
                                    sender_jid,
                                    sender_name: revoker_name,
                                    text: String::new(),
                                    timestamp: 0,
                                    deleted_at: Utc::now().timestamp(),
                                    media: None,
                                    content_known: false,
                                },
                            };
                            guard.deleted_archive.push(record);
                            if guard.deleted_archive.len() > 500 {
                                let overflow = guard.deleted_archive.len() - 500;
                                guard.deleted_archive.drain(0..overflow);
                            }
                            let (apath, asnap) =
                                (guard.archive_path.clone(), guard.deleted_archive.clone());
                            tokio::task::spawn_blocking(move || {
                                save_deleted_archive_sync(&apath, &asnap)
                            });
                        }
                    }
                    continue;
                }
            }

            if let Some(pm) = base_msg.protocol_message.as_option() {
                if pm.r#type.map(|t| t as i32) == Some(14) {
                    if let Some(target_id) = pm.key.as_option().and_then(|k| k.id.as_deref())
                        && let Some(edited) = pm.edited_message.as_option()
                        && let Some(new_text) = extract_message_text(edited)
                    {
                        if let Some(list) = guard.messages.get_mut(&chat_jid)
                            && let Some(target) = list.iter_mut().find(|m| m.id == target_id)
                        {
                            target.text = new_text;
                            target.edited = true;
                            updated_msgs.push(target.clone());
                            emitted_any = true;
                        }
                    }
                    continue;
                }
            }

            if let Some(reaction) = base_msg.reaction_message.as_option() {
                if let Some(target_id) = reaction
                    .key
                    .as_option()
                    .and_then(|k| k.id.as_deref())
                {
                    let emoji = reaction.text.clone().unwrap_or_default();
                    let reactor = if inbound.info.source.is_from_me {
                        "me".to_string()
                    } else {
                        inbound.info.source.sender.to_non_ad().to_string()
                    };
                    if let Some(list) = guard.messages.get_mut(&chat_jid)
                        && let Some(target) = list.iter_mut().find(|m| m.id == target_id)
                    {
                        target.reactions.retain(|r| r.sender != reactor);
                        if !emoji.is_empty() {
                            target.reactions.push(ReactionItem {
                                emoji,
                                sender: reactor,
                            });
                        }
                        updated_msgs.push(target.clone());
                        emitted_any = true;
                    }
                }
                continue;
            }

            let Some(text) = extract_message_text(&inbound.message) else {
                continue;
            };
            let sender_jid = inbound.info.source.sender.to_string();
            let sender_name = if inbound.info.source.is_from_me {
                "Вы".to_string()
            } else if !inbound.info.push_name.trim().is_empty() {
                inbound.info.push_name.clone()
            } else {
                format_jid_label(&sender_jid)
            };

            let is_group_chat = inbound.info.source.is_group || chat_jid.ends_with("@g.us");
            if !inbound.info.source.is_from_me
                && !is_group_chat
                && !inbound.info.push_name.trim().is_empty()
            {
                if guard.push_names.get(&chat_jid).map(String::as_str)
                    != Some(inbound.info.push_name.as_str())
                {
                    guard
                        .push_names
                        .insert(chat_jid.clone(), inbound.info.push_name.clone());

                    let (pn_path, pn_snapshot) =
                        (guard.push_names_path.clone(), guard.push_names.clone());
                    tokio::task::spawn_blocking(move || {
                        save_push_names_sync(&pn_path, &pn_snapshot)
                    });
                    guard.name_resolve_notify.notify_one();
                }
            }

            if !guard.chats.contains_key(&chat_jid) {
                guard.chats.insert(
                    chat_jid.clone(),
                    ChatSummary {
                        jid: chat_jid.clone(),
                        name: format_jid_label(&chat_jid),
                        last_message: String::new(),
                        last_timestamp: 0,
                        unread_count: 0,
                        is_group: is_group_chat,
                        phone: None,
                        last_from_me: false,
                        last_status: 0,
                        last_msg_id: None,
                        name_source: String::new(),
                    },
                );
                guard.name_resolve_notify.notify_one();
            }

            let (quoted_participant, quoted_text) = extract_quote(&inbound.message);
            let chat_user = chat_jid.split('@').next().unwrap_or("").to_string();
            let sender_user = sender_jid
                .split('@')
                .next()
                .unwrap_or("")
                .split(':')
                .next()
                .unwrap_or("")
                .to_string();
            let quoted_sender = quoted_participant.map(|p| {
                let participant_user = p
                    .split('@')
                    .next()
                    .unwrap_or("")
                    .split(':')
                    .next()
                    .unwrap_or("")
                    .to_string();
                let chat_name = guard.chats.get(&chat_jid).map(|c| c.name.clone());
                let push = (participant_user == sender_user
                    && !inbound.info.push_name.trim().is_empty())
                .then(|| inbound.info.push_name.clone());
                format_quote_label(
                    &p,
                    &chat_user,
                    is_group_chat,
                    chat_name.as_deref(),
                    push.as_deref(),
                )
            });
            let media = extract_media_attachment(&inbound.message);
            let mut msg_view_once = false;
            let _ = unwrap_message_wrappers(&inbound.message, &mut msg_view_once, 0);
            let text_for_notify = text.clone();
            let sender_jid_full = sender_jid.clone();

            let sender_user_part = sender_jid
                .split('@')
                .next()
                .unwrap_or("")
                .split(':')
                .next()
                .unwrap_or("")
                .to_string();
            let sender_phone = if is_group_chat && sender_jid.contains("@s.whatsapp.net") {
                Some(format_phone_display(&sender_user_part))
            } else {
                None
            };
            let ui_msg = UiMessage {
                id: inbound.info.id.clone(),
                chat_jid: chat_jid.clone(),
                sender: sender_jid,
                sender_name: sender_name.clone(),
                from_me: inbound.info.source.is_from_me,
                text,
                timestamp: inbound.info.timestamp.timestamp(),
                quoted_sender,
                quoted_text,
                status: if inbound.info.source.is_from_me { 1 } else { 0 },
                media,
                reactions: Vec::new(),
                starred: false,
                edited: false,
                deleted: false,
                view_once: msg_view_once,
                sender_phone,
                revoked_by_peer: false,
            };

            let msg_id_for_emit = ui_msg.id.clone();
            let inserted = guard.upsert_message(ui_msg.clone(), None);

            let emitted_msg = guard
                .messages
                .get(&chat_jid)
                .and_then(|list| list.iter().find(|m| m.id == msg_id_for_emit))
                .cloned()
                .unwrap_or(ui_msg);
            let _ = app.emit("wa:message", emitted_msg);
            emitted_any = true;
            if inserted && !inbound.info.source.is_from_me {
                if is_group_chat
                    && sender_jid_full.contains("@lid")
                    && !pending_lid_senders.contains(&sender_jid_full)
                {
                    pending_lid_senders.push(sender_jid_full);
                }
                let is_active = guard.active_chat.as_deref() == Some(chat_jid.as_str());
                if is_active {
                    auto_read.push((chat_jid.clone(), inbound.info.id.clone()));
                } else {
                    if let Some(chat) = guard.chats.get_mut(&chat_jid) {
                        chat.unread_count = chat.unread_count.saturating_add(1);
                    }

                    if notify_payload.is_none() {
                        let chat_name = guard
                            .chats
                            .get(&chat_jid)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| chat_jid.clone());
                        notify_payload = Some(NotifyPayload {
                            chat_jid: chat_jid.clone(),
                            chat_name,
                            sender_name: sender_name.clone(),
                            text: text_for_notify,
                            is_group: is_group_chat,
                        });
                    }
                }
            }
        }
        if emitted_any {
            Some((guard.sorted_chats(), guard.persist_cache_snapshot()))
        } else {
            None
        }
    };
    for um in updated_msgs {
        let _ = app.emit("wa:message-updated", um);
    }
    if let Some((chats, (path, cache))) = persist_data {
        let _ = app.emit("wa:chats-updated", chats);
        spawn_persist_cache(path, cache);
    }

    if !auto_read.is_empty() {
        let (client_opt, suppress) = {
            let guard = state.lock().await;
            (
                guard.client.clone(),
                guard.ghost.hide_read_receipts || guard.ghost.hide_delivery,
            )
        };
        if !suppress
            && let Some(client) = client_opt
            && client.is_logged_in()
        {
            for (chat_jid, msg_id) in auto_read {
                if let Ok(parsed) = chat_jid.parse::<Jid>() {
                    let ids = [msg_id.as_str()];
                    let _ = client.mark_as_read(&parsed, None, &ids).await;
                }
            }
        }
        if suppress {
            return;
        }

        let (client_opt, hide_online) = {
            let guard = state.lock().await;
            (guard.client.clone(), guard.ghost.hide_online)
        };
        if hide_online
            && let Some(client) = client_opt
        {
            let _ = client.presence().set_unavailable().await;
        }
    }

    if let Some(payload) = notify_payload {
        let (enabled, client_opt) = {
            let guard = state.lock().await;
            (guard.ghost.notifications_enabled, guard.client.clone())
        };
        let _ = app.emit("wa:notify", payload.clone());
        if enabled
            && let Some(client) = client_opt
            && client.is_logged_in()
        {
            let title = if payload.is_group {
                format!("{}: {}", payload.chat_name, payload.sender_name)
            } else {
                payload.chat_name.clone()
            };
            show_native_notification(&app, &title, &payload.text);
        }
    }

    if !pending_lid_senders.is_empty() {
        let st = state.clone();
        let ap = app.clone();
        tokio::spawn(async move {
            resolve_sender_phones(&ap, &st, pending_lid_senders).await;
        });
    }
}

async fn resolve_sender_phones(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    senders: Vec<String>,
) {
    let client_opt = { state.lock().await.client.clone() };
    let Some(client) = client_opt else {
        return;
    };
    if !client.is_logged_in() {
        return;
    }

    let mut resolved: HashMap<String, String> = HashMap::new();
    for sender in &senders {
        if let Ok(jid) = sender.parse::<Jid>()
            && let Ok(Some(entry)) = client.get_lid_pn_entry(&jid).await
        {
            resolved.insert(
                sender.clone(),
                format_phone_display(entry.phone_number.as_ref()),
            );
        }
    }
    if resolved.is_empty() {
        return;
    }

    let (changed, persist) = {
        let mut guard = state.lock().await;
        let mut changed = 0usize;
        for list in guard.messages.values_mut() {
            for m in list.iter_mut() {
                if let Some(p) = resolved.get(&m.sender)
                    && m.sender_phone.is_none()
                {
                    m.sender_phone = Some(p.clone());
                    changed += 1;
                }
            }
        }
        let persist = (changed > 0).then(|| guard.persist_cache_snapshot());
        (changed, persist)
    };
    if changed > 0 {
        let _ = app.emit("wa:sender-phones", resolved);
        if let Some((path, cache)) = persist {
            spawn_persist_cache(path, cache);
        }
    }
}

async fn ensure_bot_started(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
) -> Result<Arc<Client>, String> {
    let (old_handle, session_path) = {
        let mut guard = state.lock().await;
        let is_dead_status = matches!(
            guard.status,
            ConnectionStatus::Disconnected | ConnectionStatus::LoggedOut | ConnectionStatus::Error
        );
        if let Some(client) = &guard.client {
            if !is_dead_status || client.is_connected() || client.is_logged_in() {
                return Ok(client.clone());
            }
        }
        guard.client = None;
        guard.qr = None;
        guard.pair_code = None;
        (guard.bot_handle.take(), guard.session_path.clone())
    };

    if let Some(handle) = old_handle {
        handle.shutdown().await;
    }

    if let Some(parent) = session_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Не удалось создать папку данных {}: {e}", parent.display()))?;
    }

    set_status(
        app,
        state,
        ConnectionStatus::Connecting,
        Some("Подключение к серверам WhatsApp...".to_string()),
    )
    .await;
    emit_log(
        app,
        state,
        "info",
        format!("Загрузка сессии: {}", session_path.display()),
    )
    .await;

    let session_path_str = session_path.to_string_lossy().to_string();
    let store = SqliteStore::new(&session_path_str)
        .await
        .map_err(|e| format!("Ошибка открытия SQLite хранилища: {e}"))?;

    let app_ev = app.clone();
    let state_ev = state.clone();
    let app_hook = app.clone();
    let state_hook = state.clone();

    let bot = Bot::builder()
        .with_backend(store)
        .with_device_props(
            DevicePropsOverride::new()
                .with_os("Windows")
                .with_platform_type(PlatformType::CHROME),
        )
        .with_inbound_durability_hook(GhostDurabilityHook {
            app: app_hook,
            state: state_hook,
        })
        .on_event(move |event, client| {
            let app = app_ev.clone();
            let state = state_ev.clone();
            async move {
                handle_whatsapp_event(&app, &state, event, client).await;
            }
        })
        .build()
        .await
        .map_err(|e| format!("Ошибка создания клиента WhatsApp: {e}"))?;

    let handle = bot.spawn();
    let client = handle.client();

    {
        let mut guard = state.lock().await;
        guard.bot_handle = Some(handle);
        guard.client = Some(client.clone());
    }

    emit_log(
        app,
        state,
        "info",
        "Клиент WhatsApp запущен, восстановление сессии / ожидание авторизации...",
    )
    .await;

    Ok(client)
}

async fn handle_whatsapp_event(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    event: Arc<Event>,
    client: Arc<Client>,
) {
    match &*event {
        Event::PairingQrCode(qr) => {
            let timeout_secs = qr.timeout.as_secs().max(15);
            match qr_to_svg(&qr.code) {
                Ok(svg) => {
                    let payload = QrPayload {
                        svg,
                        raw: qr.code.clone(),
                        timeout_secs,
                    };
                    let should_update_status = {
                        let mut guard = state.lock().await;
                        guard.qr = Some(payload.clone());
                        guard.status != ConnectionStatus::PairCodeReady
                            && guard.status != ConnectionStatus::Connected
                    };
                    let _ = app.emit("wa:qr", payload);
                    if should_update_status {
                        set_status(
                            app,
                            state,
                            ConnectionStatus::QrReady,
                            Some(
                                "Отсканируйте QR-код в WhatsApp или войдите по номеру телефона"
                                    .to_string(),
                            ),
                        )
                        .await;
                    }
                    emit_log(
                        app,
                        state,
                        "info",
                        format!("Получен новый QR-код (действителен {timeout_secs} сек.)"),
                    )
                    .await;
                }
                Err(e) => {
                    emit_log(app, state, "error", format!("Ошибка генерации SVG QR: {e}")).await;
                }
            }
        }

        Event::PairingQrCodesExhausted(_) => {
            {
                let mut guard = state.lock().await;
                guard.qr = None;
                guard.client = None;
            }
            set_status(
                app,
                state,
                ConnectionStatus::Disconnected,
                Some(
                    "Срок действия QR-кодов истёк. Нажмите «Обновить QR» или запросите код по номеру."
                        .to_string(),
                ),
            )
            .await;
            emit_log(
                app,
                state,
                "warn",
                "Лимит обновлений QR-кода исчерпан - при следующем запросе соединение откроется заново",
            )
            .await;
        }

        Event::PairingCode(pc) => {
            let formatted = format_pair_code(&pc.code);
            let timeout_secs = pc.timeout.as_secs().max(60);
            let payload = PairCodePayload {
                code: pc.code.clone(),
                formatted_code: formatted.clone(),
                timeout_secs,
            };
            {
                let mut guard = state.lock().await;
                guard.pair_code = Some(payload.clone());
            }
            let _ = app.emit("wa:pair-code", payload);
            set_status(
                app,
                state,
                ConnectionStatus::PairCodeReady,
                Some(format!("Введите код {formatted} на телефоне")),
            )
            .await;
            emit_log(
                app,
                state,
                "info",
                format!("Сгенерирован код привязки: {formatted} (действителен {timeout_secs} сек.)"),
            )
            .await;
        }

        Event::PairingCodeRefresh(r) => {
            emit_log(
                app,
                state,
                "warn",
                format!(
                    "Сервер запросил обновление кода привязки (force_manual={})",
                    r.force_manual
                ),
            )
            .await;
            let _ = app.emit(
                "wa:pair-code-error",
                "Срок действия кода истёк - нажмите «Получить код» снова.",
            );
        }

        Event::PairingCodeError(err) => {
            let mut msg = format!("Ошибка кода привязки: {}", err.error);
            if let Some(backoff) = err.backoff {
                msg.push_str(&format!(
                    " (сервер просит подождать {} сек.)",
                    backoff.as_secs()
                ));
            } else if err.error.contains("400") || err.error.to_lowercase().contains("bad-request") {
                msg.push_str(" - возможно, сработал лимит запросов WhatsApp (rate-limit). Подождите 1-2 минуты или войдите по QR-коду.");
            }
            emit_log(app, state, "error", msg.clone()).await;
            let _ = app.emit("wa:pair-code-error", msg);
        }

        Event::PairPasskeyRequest(_) => {
            emit_log(
                app,
                state,
                "warn",
                "Сервер WhatsApp запросил Passkey (SHORTCAKE_PASSKEY). Используйте QR-код или подтверждение на телефоне.",
            )
            .await;
        }

        Event::PairPasskeyConfirmation(c) => {
            let formatted = format_pair_code(&c.code);
            emit_log(
                app,
                state,
                "info",
                format!("Подтверждение Passkey - код: {formatted}"),
            )
            .await;
            let payload = PairCodePayload {
                code: c.code.clone(),
                formatted_code: formatted.clone(),
                timeout_secs: 180,
            };
            {
                let mut guard = state.lock().await;
                guard.pair_code = Some(payload.clone());
            }
            let _ = app.emit("wa:pair-code", payload);
        }

        Event::PairPasskeyError(e) => {
            emit_log(app, state, "error", format!("Ошибка Passkey привязки: {e:?}")).await;
        }

        Event::PairSuccess(info) => {
            let non_ad_id = info.id.to_non_ad().to_string();
            let acc = AccountInfo {
                phone: format_jid_label(&non_ad_id),
                push_name: if info.business_name.trim().is_empty() {
                    format_jid_label(&non_ad_id)
                } else {
                    info.business_name.clone()
                },
                about: String::new(),
                jid: non_ad_id,
                lid: Some(info.lid.to_non_ad().to_string()),
            };
            {
                let mut guard = state.lock().await;
                guard.qr = None;
                guard.pair_code = None;
                guard.account = Some(acc.clone());
            }
            let _ = app.emit("wa:account", acc);
            set_status(
                app,
                state,
                ConnectionStatus::Pairing,
                Some("Устройство успешно привязано! Завершаем подключение...".to_string()),
            )
            .await;
            emit_log(
                app,
                state,
                "info",
                format!("Привязка успешна: {} ({})", info.id, info.platform),
            )
            .await;
        }

        Event::PairError(err) => {
            let msg = format!("Ошибка привязки устройства: {}", err.error);
            set_status(app, state, ConnectionStatus::Error, Some(msg.clone())).await;
            emit_log(app, state, "error", msg).await;
        }

        Event::Connected(_) => {
            let existing_about = {
                state
                    .lock()
                    .await
                    .account
                    .as_ref()
                    .map(|a| a.about.clone())
                    .filter(|s| !s.is_empty())
            };
            let account = build_account_info(&client, existing_about);
            {
                let mut guard = state.lock().await;
                guard.qr = None;
                guard.pair_code = None;
                if let Some(acc) = account.clone() {
                    guard.account = Some(acc);
                }
            }
            if let Some(acc) = account {
                let _ = app.emit("wa:account", acc);
            }
            set_status(
                app,
                state,
                ConnectionStatus::Connected,
                Some("Подключено к WhatsApp".to_string()),
            )
            .await;
            emit_log(app, state, "info", "Сессия активна - подключено к WhatsApp!").await;

            let app_bg = app.clone();
            let state_bg = state.clone();
            let client_bg = client.clone();
            tokio::spawn(async move {
                let hide_online = { state_bg.lock().await.ghost.hide_online };
                if hide_online {
                    let _ = client_bg.presence().set_unavailable().await;
                }
                if let Some(about) = fetch_own_about(&client_bg).await {
                    let updated = {
                        let mut guard = state_bg.lock().await;
                        if let Some(acc) = guard.account.as_mut() {
                            acc.about = about;
                            Some(acc.clone())
                        } else {
                            None
                        }
                    };
                    if let Some(acc) = updated {
                        let _ = app_bg.emit("wa:account", acc);
                    }
                }

                if let Some(own_jid) = client_bg.pn().map(|j| j.to_non_ad().to_string()) {
                    if let Ok(uri_opt) =
                        fetch_and_cache_avatar(&app_bg, &state_bg, own_jid.clone(), true).await
                    {
                        let _ = app_bg.emit(
                            "wa:avatar-updated",
                            serde_json::json!({ "jid": own_jid, "uri": uri_opt }),
                        );
                    }
                }

                tokio::time::sleep(Duration::from_secs(4)).await;
                if client_bg.is_logged_in() {
                    let fresh_pn = client_bg.push_name();
                    let updated = {
                        let mut guard = state_bg.lock().await;
                        if let Some(acc) = guard.account.as_mut() {
                            if !fresh_pn.trim().is_empty() && acc.push_name != fresh_pn {
                                acc.push_name = fresh_pn;
                                Some(acc.clone())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(acc) = updated {
                        let _ = app_bg.emit("wa:account", acc);
                    }
                }
            });

            let app_names = app.clone();
            let state_names = state.clone();
            let client_names = client.clone();
            let notify_names = { state.lock().await.name_resolve_notify.clone() };
            tokio::spawn(async move {

                tokio::time::sleep(Duration::from_secs(5)).await;
                loop {
                    if !client_names.is_connected() {
                        break;
                    }
                    resolve_chat_names_once(&app_names, &state_names, &client_names).await;
                    tokio::select! {
                        _ = notify_names.notified() => {

                            tokio::time::sleep(Duration::from_secs(3)).await;
                        }
                        _ = tokio::time::sleep(Duration::from_secs(90)) => {}
                    }
                }
            });
        }

        Event::SelfPushNameUpdated(upd) => {
            let updated = {
                let mut guard = state.lock().await;
                if let Some(acc) = guard.account.as_mut() {
                    acc.push_name = upd.new_name.clone();
                    Some(acc.clone())
                } else {
                    None
                }
            };
            if let Some(acc) = updated {
                let _ = app.emit("wa:account", acc);
            }
        }

        Event::UserAboutUpdate(upd) => {
            let upd_jid = upd.jid.to_non_ad().to_string();
            let updated = {
                let mut guard = state.lock().await;
                if let Some(acc) = guard.account.as_mut()
                    && acc.jid == upd_jid
                {
                    acc.about = upd.status.clone();
                    Some(acc.clone())
                } else {
                    None
                }
            };
            if let Some(acc) = updated {
                let _ = app.emit("wa:account", acc);
            }
        }

        Event::Disconnected(d) => {
            let current = { state.lock().await.status.clone() };
            if current != ConnectionStatus::LoggedOut {
                set_status(
                    app,
                    state,
                    ConnectionStatus::Disconnected,
                    Some("Соединение прервано, переподключение...".to_string()),
                )
                .await;
            }
            emit_log(app, state, "warn", format!("Отключено от сервера: {d:?}")).await;
        }

        Event::LoggedOut(info) => {
            {
                let mut guard = state.lock().await;
                guard.qr = None;
                guard.pair_code = None;
                guard.account = None;
                guard.client = None;
            }
            set_status(
                app,
                state,
                ConnectionStatus::LoggedOut,
                Some(format!(
                    "Выход из аккаунта ({:?}). Сбросьте сессию для нового входа.",
                    info.reason
                )),
            )
            .await;
            emit_log(
                app,
                state,
                "warn",
                format!("Сессия завершена (LoggedOut): {:?}", info.reason),
            )
            .await;
        }

        Event::ConnectFailure(f) => {
            let msg = format!(
                "Ошибка подключения: {:?}{}",
                f.reason,
                f.message
                    .as_deref()
                    .map(|m| format!(" ({m})"))
                    .unwrap_or_default()
            );
            set_status(app, state, ConnectionStatus::Error, Some(msg.clone())).await;
            emit_log(app, state, "error", msg).await;
        }

        Event::StreamError(s) => {
            let msg = format!("Ошибка потока WhatsApp: {}", s.code);
            emit_log(app, state, "error", msg).await;
        }

        Event::TemporaryBan(ban) => {
            let msg = format!("Временная блокировка аккаунта: {ban:?}");
            set_status(app, state, ConnectionStatus::Error, Some(msg.clone())).await;
            emit_log(app, state, "error", msg).await;
        }

        Event::ClientOutdated(_) => {
            let msg = "Сервер сообщил, что версия протокола клиента устарела (ClientOutdated)."
                .to_string();
            set_status(app, state, ConnectionStatus::Error, Some(msg.clone())).await;
            emit_log(app, state, "error", msg).await;
        }

        Event::Receipt(r) => {
            use whatsapp_rust::wacore::types::presence::ReceiptType;

            if matches!(r.r#type, ReceiptType::ReadSelf | ReceiptType::PlayedSelf) {
                let chat_non_ad = r.source.chat.to_non_ad().to_string();
                let chat_user = chat_non_ad.split('@').next().unwrap_or("");
                let updated_chats = {
                    let mut guard = state.lock().await;
                    let mut changed = false;
                    for (jid, chat) in guard.chats.iter_mut() {
                        let u = jid.split('@').next().unwrap_or("");
                        if (jid == &chat_non_ad || (!chat_user.is_empty() && u == chat_user))
                            && chat.unread_count > 0
                        {
                            chat.unread_count = 0;
                            changed = true;
                        }
                    }
                    changed.then(|| (guard.sorted_chats(), guard.persist_cache_snapshot()))
                };
                if let Some((chats, (path, cache))) = updated_chats {
                    let _ = app.emit("wa:chats-updated", chats);
                    spawn_persist_cache(path, cache);
                }
                return;
            }

            let level: u8 = match &r.r#type {
                ReceiptType::Delivered => 2,
                ReceiptType::Read | ReceiptType::Played => 3,
                _ => 0,
            };

            {
                let diag = { state.lock().await.resolver_log_path.clone() };
                let ids: Vec<String> = r.message_ids.iter().map(|i| i.to_string()).collect();
                append_resolver_log(
                    &diag,
                    &format!(
                        "receipt: type={:?} from_me={} chat={} sender={} level={} ids={}",
                        r.r#type,
                        r.source.is_from_me,
                        r.source.chat,
                        r.source.sender,
                        level,
                        ids.join(",")
                    ),
                );
            }

            if level == 0 {
                return;
            }

            let participant = r.source.sender.to_non_ad().to_string();
            let is_group = r.source.is_group || r.source.chat.to_string().ends_with("@g.us");
            let group_jid_str = r.source.chat.to_non_ad().to_string();

            let mut total: usize = 1;
            if is_group {
                let cached = { state.lock().await.group_sizes.get(&group_jid_str).copied() };
                total = match cached {
                    Some(n) => n,
                    None => {
                        let me_users: Vec<String> = [client.pn(), client.lid()]
                            .into_iter()
                            .flatten()
                            .map(|j| {
                                j.to_non_ad()
                                    .to_string()
                                    .split('@')
                                    .next()
                                    .unwrap_or("")
                                    .to_string()
                            })
                            .collect();
                        let size = match client
                            .groups()
                            .get_metadata(&r.source.chat.to_non_ad())
                            .await
                        {
                            Ok(meta) => meta
                                .participants
                                .iter()
                                .filter(|p| {
                                    let u = p.jid.to_non_ad().to_string();
                                    let user = u.split('@').next().unwrap_or("");
                                    !me_users.iter().any(|m| m == user)
                                })
                                .count()
                                .max(1),
                            Err(_) => 0,
                        };
                        if size > 0 {
                            state
                                .lock()
                                .await
                                .group_sizes
                                .insert(group_jid_str.clone(), size);
                        }

                        if size == 0 { usize::MAX } else { size }
                    }
                };
            }

            let (updates, chats_update, persist) = {
                let mut guard = state.lock().await;
                let mut updates: Vec<MessageStatusPayload> = Vec::new();
                let mut preview_changed = false;
                let mut receipts_changed = false;
                for id in r.message_ids.iter() {
                    let id_str = id.to_string();
                    let track = guard.receipts.entry(id_str.clone()).or_default();
                    if track.delivered.insert(participant.clone()) {
                        receipts_changed = true;
                    }
                    if level >= 3 && track.read.insert(participant.clone()) {
                        receipts_changed = true;
                    }
                    let delivered_n = track.delivered.len();
                    let read_n = track.read.len();
                    let computed: u8 = if read_n >= total {
                        3
                    } else if delivered_n >= total {
                        2
                    } else {
                        1
                    };

                    let mut preview_updates: Vec<(String, u8)> = Vec::new();
                    for (chat_key, list) in guard.messages.iter_mut() {
                        if let Some(pos) = list.iter().position(|m| m.id == id_str && m.from_me) {
                            let target_ts = list[pos].timestamp;
                            let target_chat = list[pos].chat_jid.clone();
                            if computed > list[pos].status {
                                list[pos].status = computed;
                                preview_updates.push((target_chat.clone(), computed));
                                updates.push(MessageStatusPayload {
                                    chat_jid: target_chat.clone(),
                                    id: id_str.clone(),
                                    status: computed,
                                });
                            }

                            if !is_group && !chat_key.ends_with("@g.us") && computed >= 2 {
                                for earlier in list.iter_mut() {
                                    if earlier.from_me
                                        && earlier.timestamp <= target_ts
                                        && earlier.status < computed
                                    {
                                        earlier.status = computed;
                                        updates.push(MessageStatusPayload {
                                            chat_jid: target_chat.clone(),
                                            id: earlier.id.clone(),
                                            status: computed,
                                        });
                                    }
                                }
                            }
                            break;
                        }
                    }
                    for (chat_jid, status) in preview_updates {
                        if let Some(chat) = guard.chats.get_mut(&chat_jid)
                            && chat.last_msg_id.as_deref() == Some(id_str.as_str())
                            && chat.last_status < status
                        {
                            chat.last_status = status;
                            preview_changed = true;
                        }
                    }
                }
                let chats_update = preview_changed.then(|| guard.sorted_chats());
                let persist = if updates.is_empty() && !receipts_changed {
                    None
                } else {
                    Some(guard.persist_cache_snapshot())
                };
                (updates, chats_update, persist)
            };

            for u in updates {
                let _ = app.emit("wa:message-status", u);
            }
            if let Some(chats) = chats_update {
                let _ = app.emit("wa:chats-updated", chats);
            }
            if let Some((path, cache)) = persist {
                spawn_persist_cache(path, cache);
            }
        }

        Event::MarkChatAsReadUpdate(upd) => {
            let chat_non_ad = upd.jid.to_non_ad().to_string();
            let chat_user = chat_non_ad.split('@').next().unwrap_or("");
            let is_read = upd.action.read.unwrap_or(true);
            let updated_chats = {
                let mut guard = state.lock().await;
                let mut changed = false;
                for (jid, chat) in guard.chats.iter_mut() {
                    let u = jid.split('@').next().unwrap_or("");
                    if jid == &chat_non_ad || (!chat_user.is_empty() && u == chat_user) {
                        if is_read && chat.unread_count > 0 {
                            chat.unread_count = 0;
                            changed = true;
                        } else if !is_read && chat.unread_count == 0 {
                            chat.unread_count = 1;
                            changed = true;
                        }
                    }
                }
                changed.then(|| (guard.sorted_chats(), guard.persist_cache_snapshot()))
            };
            if let Some((chats, (path, cache))) = updated_chats {
                let _ = app.emit("wa:chats-updated", chats);
                spawn_persist_cache(path, cache);
            }
        }

        Event::UndecryptableMessage(u) => {
            let chat_jid = u.info.source.chat.to_string();
            if chat_jid == "status@broadcast" {
                return;
            }
            {
                let diag = { state.lock().await.resolver_log_path.clone() };
                append_resolver_log(
                    &diag,
                    &format!(
                        "undecryptable: id={} chat={} sender={} mode={:?}",
                        u.info.id, u.info.source.chat, u.info.source.sender, u.decrypt_fail_mode
                    ),
                );
            }
            let sender_jid = u.info.source.sender.to_string();
            let sender_name = if u.info.source.is_from_me {
                "Вы".to_string()
            } else if !u.info.push_name.trim().is_empty() {
                u.info.push_name.clone()
            } else {
                format_jid_label(&sender_jid)
            };
            let placeholder = UiMessage {
                id: u.info.id.clone(),
                chat_jid: chat_jid.clone(),
                sender: sender_jid,
                sender_name,
                from_me: u.info.source.is_from_me,
                text: "[Ожидание расшифровки сообщения...]".to_string(),
                timestamp: u.info.timestamp.timestamp(),
                quoted_sender: None,
                quoted_text: None,
                status: if u.info.source.is_from_me { 1 } else { 0 },
                media: None,
                reactions: Vec::new(),
                starred: false,
                edited: false,
                deleted: false,
                view_once: false,
                sender_phone: None,
                revoked_by_peer: false,
            };
            let persist = {
                let mut guard = state.lock().await;
                let inserted = guard.upsert_message(placeholder.clone(), None);
                inserted.then(|| (guard.sorted_chats(), guard.persist_cache_snapshot()))
            };
            if let Some((chats, (path, cache))) = persist {
                let _ = app.emit("wa:message", placeholder);
                let _ = app.emit("wa:chats-updated", chats);
                spawn_persist_cache(path, cache);
            }
        }

        Event::PictureUpdate(upd) => {
            let jid_str = upd.jid.to_string();
            let avatar_file = {
                let mut guard = state.lock().await;
                guard.avatar_cache.remove(&jid_str);
                guard.avatars_dir.join(sanitize_avatar_filename(&jid_str))
            };
            let _ = std::fs::remove_file(avatar_file);
            let _ = app.emit("wa:avatar-invalidated", jid_str);
        }

        Event::Messages(batch) => {
            process_inbound_messages(app, state, &batch.messages).await;
        }

        Event::HistorySync(lazy) => {
            let lazy_clone = (**lazy).clone();
            let decoded = tokio::task::spawn_blocking(move || {
                let Some(hs) = lazy_clone.get() else {
                    return Vec::new();
                };
                let mut out: Vec<(String, Option<String>, u32, i64, Vec<UiMessage>)> = Vec::new();
                for conv in &hs.conversations {
                    let chat_jid = conv.id.clone();
                    if chat_jid.is_empty() || chat_jid == "status@broadcast" {
                        continue;
                    }
                    let name = conv
                        .name
                        .clone()
                        .or_else(|| conv.display_name.clone())
                        .filter(|s| !s.trim().is_empty());
                    let unread = conv.unread_count.unwrap_or(0);
                    let conv_ts = conv.conversation_timestamp.unwrap_or(0) as i64;
                    let mut msgs = Vec::new();
                    for hmsg in &conv.messages {
                        let Some(web_msg) = hmsg.message.as_option() else {
                            continue;
                        };
                        let Some(key) = web_msg.key.as_option() else {
                            continue;
                        };
                        let Some(inner) = web_msg.message.as_option() else {
                            continue;
                        };
                        let Some(text) = extract_message_text(inner) else {
                            continue;
                        };
                        let id = key.id.clone().unwrap_or_else(|| {
                            format!("hs-{}-{}", chat_jid, web_msg.message_timestamp.unwrap_or(0))
                        });
                        let from_me = key.from_me.unwrap_or(false);
                        let sender = key
                            .participant
                            .clone()
                            .or_else(|| web_msg.participant.clone())
                            .unwrap_or_else(|| chat_jid.clone());
                        let sender_name = if from_me {
                            "Вы".to_string()
                        } else if let Some(pn) =
                            web_msg.push_name.as_deref().filter(|s| !s.trim().is_empty())
                        {
                            pn.to_string()
                        } else {
                            format_jid_label(&sender)
                        };
                        let ts = web_msg.message_timestamp.unwrap_or(0) as i64;
                        let (quoted_participant, quoted_text) = extract_quote(inner);
                        let chat_user = chat_jid.split('@').next().unwrap_or("").to_string();
                        let conv_is_group = chat_jid.ends_with("@g.us");
                        let quoted_sender = quoted_participant.map(|p| {
                            let participant_user = p
                                .split('@')
                                .next()
                                .unwrap_or("")
                                .split(':')
                                .next()
                                .unwrap_or("")
                                .to_string();
                            let sender_user = sender
                                .split('@')
                                .next()
                                .unwrap_or("")
                                .split(':')
                                .next()
                                .unwrap_or("")
                                .to_string();
                            let push = (participant_user == sender_user)
                                .then(|| {
                                    web_msg
                                        .push_name
                                        .as_deref()
                                        .filter(|s| !s.trim().is_empty())
                                        .map(String::from)
                                })
                                .flatten();
                            format_quote_label(
                                &p,
                                &chat_user,
                                conv_is_group,
                                name.as_deref(),
                                push.as_deref(),
                            )
                        });
                        let media = extract_media_attachment(inner);
                        let hist_status: u8 = if from_me {
                            match web_msg.status.map(|s| s as i32) {
                                Some(4) | Some(5) => 3,
                                Some(3) => 2,
                                Some(2) => 1,
                                _ => 1,
                            }
                        } else {
                            0
                        };
                        msgs.push(UiMessage {
                            id,
                            chat_jid: chat_jid.clone(),
                            sender,
                            sender_name,
                            from_me,
                            text,
                            timestamp: ts,
                            quoted_sender,
                            quoted_text,
                            status: hist_status,
                            media,
                            reactions: Vec::new(),
                            starred: false,
                            edited: false,
                            deleted: false,
                            view_once: false,
                            sender_phone: None,
                            revoked_by_peer: false,
                        });
                    }
                    out.push((chat_jid, name, unread, conv_ts, msgs));
                }
                out
            })
            .await
            .unwrap_or_default();

            if !decoded.is_empty() {
                let count = decoded.len();
                let (chats, (path, cache)) = {
                    let mut guard = state.lock().await;
                    for (chat_jid, name, unread, conv_ts, msgs) in decoded {
                        let is_group = chat_jid.ends_with("@g.us");
                        let display = name
                            .clone()
                            .unwrap_or_else(|| format_jid_label(&chat_jid));
                        let entry = guard.chats.entry(chat_jid.clone()).or_insert_with(|| {
                            ChatSummary {
                                jid: chat_jid.clone(),
                                name: display.clone(),
                                last_message: String::new(),
                                last_timestamp: conv_ts,
                                unread_count: unread,
                                is_group,
                                phone: None,
                                last_from_me: false,
                                last_status: 0,
                                last_msg_id: None,

                                name_source: if name.is_some() {
                                    "history".to_string()
                                } else {
                                    String::new()
                                },
                            }
                        });
                        if let Some(n) = name.clone() {
                            entry.name = n;
                            entry.name_source = "history".to_string();
                        }
                        if conv_ts >= entry.last_timestamp {
                            entry.last_timestamp = conv_ts;
                            entry.unread_count = unread;
                        } else if unread == 0 && entry.last_from_me {
                            entry.unread_count = 0;
                        }
                        for m in msgs {
                            guard.upsert_message(m, name.clone());
                        }
                    }
                    let receipts_snap = guard.receipts.clone();
                    let InnerState {
                        messages, chats, ..
                    } = &mut *guard;
                    normalize_dm_statuses(messages, chats, &receipts_snap);
                    (guard.sorted_chats(), guard.persist_cache_snapshot())
                };
                let _ = app.emit("wa:chats-updated", chats);
                spawn_persist_cache(path, cache);

                state.lock().await.name_resolve_notify.notify_one();
                emit_log(
                    app,
                    state,
                    "info",
                    format!("Синхронизировано чатов из истории: {count}"),
                )
                .await;
            }
        }

        _ => {}
    }
}

#[tauri::command]
async fn get_state(state: State<'_, AppState>) -> Result<AppSnapshot, String> {
    let guard = state.inner.lock().await;
    Ok(guard.snapshot())
}

#[tauri::command]
async fn start_whatsapp(app: AppHandle, state: State<'_, AppState>) -> Result<AppSnapshot, String> {
    if let Err(e) = ensure_bot_started(&app, &state.inner).await {
        set_status(&app, &state.inner, ConnectionStatus::Error, Some(e.clone())).await;
        emit_log(&app, &state.inner, "error", e.clone()).await;
        return Err(e);
    }
    let guard = state.inner.lock().await;
    Ok(guard.snapshot())
}

#[tauri::command]
async fn request_pair_code(
    app: AppHandle,
    state: State<'_, AppState>,
    phone_number: String,
) -> Result<PairCodePayload, String> {
    let clean_phone = sanitize_phone_number(&phone_number)?;
    let mut client = ensure_bot_started(&app, &state.inner).await?;

    if client.is_logged_in() {
        return Err("Вы уже вошли в аккаунт WhatsApp.".to_string());
    }

    emit_log(
        &app,
        &state.inner,
        "info",
        format!("Запрос кода привязки для номера +{clean_phone}..."),
    )
    .await;

    if client.wait_for_socket(Duration::from_secs(10)).await.is_err() {
        emit_log(
            &app,
            &state.inner,
            "warn",
            "Сокет не готов - автоматически переподключаемся к WhatsApp...",
        )
        .await;
        let old_handle = {
            let mut guard = state.inner.lock().await;
            guard.client = None;
            guard.qr = None;
            guard.pair_code = None;
            guard.bot_handle.take()
        };
        if let Some(handle) = old_handle {
            handle.shutdown().await;
        }
        client = ensure_bot_started(&app, &state.inner).await?;
        client
            .wait_for_socket(Duration::from_secs(20))
            .await
            .map_err(|e| {
                format!("Не удалось подключиться к серверам WhatsApp (таймаут сокета): {e}")
            })?;
    }

    client.cancel_pair_code().await;

    let options = PairCodeOptions {
        phone_number: clean_phone,
        show_push_notification: true,
        ..Default::default()
    };

    let code = client.pair_with_code(options).await.map_err(|e| {
        let mut msg = format!("Не удалось получить код: {e}");
        if let Some(backoff) = e.backoff() {
            msg.push_str(&format!(" (подождите {} сек.)", backoff.as_secs()));
        } else if msg.contains("400") || msg.to_lowercase().contains("bad-request") {
            msg.push_str(
                " - проверьте номер или подождите 1-2 минуты (ограничение частоты WhatsApp).",
            );
        }
        msg
    })?;

    let formatted = format_pair_code(&code);
    let payload = PairCodePayload {
        code,
        formatted_code: formatted.clone(),
        timeout_secs: 180,
    };

    {
        let mut guard = state.inner.lock().await;
        guard.pair_code = Some(payload.clone());
    }
    let _ = app.emit("wa:pair-code", payload.clone());
    set_status(
        &app,
        &state.inner,
        ConnectionStatus::PairCodeReady,
        Some(format!("Введите код {formatted} на телефоне")),
    )
    .await;

    Ok(payload)
}

#[tauri::command]
async fn cancel_pair_code(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    let client = { state.inner.lock().await.client.clone() };
    if let Some(client) = client {
        client.cancel_pair_code().await;
    }
    {
        let mut guard = state.inner.lock().await;
        guard.pair_code = None;
    }
    emit_log(&app, &state.inner, "info", "Текущий код привязки отменён").await;
    Ok(())
}

async fn fetch_and_cache_avatar(
    app: &AppHandle,
    state: &Arc<Mutex<InnerState>>,
    jid: String,
    force: bool,
) -> Result<Option<String>, String> {
    let parsed_jid = match jid.parse::<Jid>() {
        Ok(j) => j.to_non_ad(),
        Err(_) => return Ok(None),
    };
    let canonical_jid = parsed_jid.to_string();

    let (client_opt, avatars_dir, http_client, is_own) = {
        let guard = state.lock().await;
        if !force {
            if let Some(cached) = guard.avatar_cache.get(&canonical_jid) {
                return Ok(cached.clone());
            }
        }
        let own = guard
            .account
            .as_ref()
            .is_some_and(|a| a.jid == canonical_jid);
        (
            guard.client.clone(),
            guard.avatars_dir.clone(),
            guard.http_client.clone(),
            own,
        )
    };

    let disk_path = avatars_dir.join(sanitize_avatar_filename(&canonical_jid));
    if !force && disk_path.exists() {
        let path_clone = disk_path.clone();
        let disk_read = tokio::task::spawn_blocking(move || {
            let age_secs = std::fs::metadata(&path_clone)
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.elapsed().ok())
                .map(|d| d.as_secs())
                .unwrap_or(u64::MAX);
            let bytes = std::fs::read(&path_clone).ok()?;
            Some((bytes, age_secs))
        })
        .await
        .ok()
        .flatten();

        if let Some((bytes, age_secs)) = disk_read
            && !bytes.is_empty()
        {
            let uri = bytes_to_image_data_uri(&bytes);
            {
                let mut guard = state.lock().await;
                guard
                    .avatar_cache
                    .insert(canonical_jid.clone(), Some(uri.clone()));
            }

            let stale_secs = if is_own { 60 } else { 300 };
            if age_secs > stale_secs {
                let app_bg = app.clone();
                let state_bg = state.clone();
                let jid_bg = canonical_jid.clone();
                let old_uri = uri.clone();
                tokio::spawn(async move {
                    if let Ok(fresh_opt) =
                        fetch_and_cache_avatar(&app_bg, &state_bg, jid_bg.clone(), true).await
                    {
                        if fresh_opt.as_deref() != Some(old_uri.as_str()) {
                            let _ = app_bg.emit(
                                "wa:avatar-updated",
                                serde_json::json!({ "jid": jid_bg, "uri": fresh_opt }),
                            );
                        }
                    }
                });
            }
            return Ok(Some(uri));
        }
    }

    let Some(client) = client_opt else {
        return Err("not_ready".to_string());
    };
    if !client.is_logged_in() {
        return Err("not_ready".to_string());
    }

    let mut lookup_jid = parsed_jid.clone();
    if parsed_jid.is_lid()
        && let Ok(Some(entry)) = client.get_lid_pn_entry(&parsed_jid).await
    {
        lookup_jid = Jid::pn(entry.phone_number.as_ref());
    }

    let pic_opt = match client
        .contacts()
        .get_profile_picture_with_timeout(&lookup_jid, !is_own, Some(Duration::from_secs(10)))
        .await
    {
        Ok(Some(p)) => Some(p),
        Ok(None) if is_own => client
            .contacts()
            .get_profile_picture_with_timeout(&lookup_jid, true, Some(Duration::from_secs(8)))
            .await
            .ok()
            .flatten(),
        Ok(None) => None,
        Err(_) => return Ok(None),
    };

    let Some(pic) = pic_opt else {
        let mut guard = state.lock().await;
        guard.avatar_cache.insert(canonical_jid, None);
        if force && disk_path.exists() {
            let _ = std::fs::remove_file(&disk_path);
        }
        return Ok(None);
    };

    if pic.url.trim().is_empty() {
        let mut guard = state.lock().await;
        guard.avatar_cache.insert(canonical_jid, None);
        return Ok(None);
    }

    let resp = match http_client.execute(HttpRequest::get(pic.url)).await {
        Ok(r) if r.status_code == 200 && !r.body.is_empty() => r.body,
        _ => return Ok(None),
    };

    let uri = bytes_to_image_data_uri(&resp);
    let save_bytes = resp;
    tokio::task::spawn_blocking(move || {
        let _ = std::fs::create_dir_all(&avatars_dir);
        let _ = std::fs::write(&disk_path, &save_bytes);
    });

    {
        let mut guard = state.lock().await;
        guard.avatar_cache.insert(canonical_jid, Some(uri.clone()));
    }

    Ok(Some(uri))
}

#[tauri::command]
async fn get_avatar(
    app: AppHandle,
    state: State<'_, AppState>,
    jid: String,
    force_refresh: Option<bool>,
) -> Result<Option<String>, String> {
    fetch_and_cache_avatar(&app, &state.inner, jid, force_refresh.unwrap_or(false)).await
}

#[tauri::command]
async fn get_my_profile(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<Option<AccountInfo>, String> {
    let client_opt = { state.inner.lock().await.client.clone() };
    let Some(client) = client_opt else {
        return Ok(state.inner.lock().await.account.clone());
    };
    let existing_about = {
        state
            .inner
            .lock()
            .await
            .account
            .as_ref()
            .map(|a| a.about.clone())
            .filter(|s| !s.is_empty())
    };
    let mut acc = build_account_info(&client, existing_about);
    if let Some(ref mut info) = acc {
        if let Some(fresh_about) = fetch_own_about(&client).await {
            info.about = fresh_about;
        }
        let mut guard = state.inner.lock().await;
        guard.account = Some(info.clone());
        let _ = app.emit("wa:account", info.clone());
    }
    Ok(acc)
}

#[tauri::command]
async fn update_push_name(
    app: AppHandle,
    state: State<'_, AppState>,
    name: String,
) -> Result<AccountInfo, String> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err("Имя не может быть пустым".to_string());
    }
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент не подключён".to_string())?;
    client
        .profile()
        .set_push_name(trimmed)
        .await
        .map_err(|e| format!("Не удалось обновить имя: {e}"))?;

    let updated = {
        let mut guard = state.inner.lock().await;
        let existing_about = guard.account.as_ref().map(|a| a.about.clone());
        let mut acc = build_account_info(&client, existing_about)
            .or_else(|| guard.account.clone())
            .ok_or_else(|| "Профиль недоступен".to_string())?;
        acc.push_name = trimmed.to_string();
        guard.account = Some(acc.clone());
        acc
    };
    let _ = app.emit("wa:account", updated.clone());
    Ok(updated)
}

#[tauri::command]
async fn update_about(
    app: AppHandle,
    state: State<'_, AppState>,
    about: String,
) -> Result<AccountInfo, String> {
    let trimmed = about.trim();
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент не подключён".to_string())?;
    client
        .profile()
        .set_status_text(trimmed)
        .await
        .map_err(|e| format!("Не удалось обновить статус (About): {e}"))?;

    let updated = {
        let mut guard = state.inner.lock().await;
        let mut acc = guard
            .account
            .clone()
            .or_else(|| build_account_info(&client, None))
            .ok_or_else(|| "Профиль недоступен".to_string())?;
        acc.about = trimmed.to_string();
        guard.account = Some(acc.clone());
        acc
    };
    let _ = app.emit("wa:account", updated.clone());
    Ok(updated)
}

#[tauri::command]
async fn update_profile_picture(
    app: AppHandle,
    state: State<'_, AppState>,
    base64_data: String,
) -> Result<String, String> {
    let bytes = base64_decode(&base64_data)?;
    if bytes.is_empty() {
        return Err("Пустой файл изображения".to_string());
    }
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент не подключён".to_string())?;
    client
        .profile()
        .set_profile_picture(bytes.clone())
        .await
        .map_err(|e| format!("Не удалось обновить фото профиля: {e}"))?;

    let uri = bytes_to_image_data_uri(&bytes);
    if let Some(own_jid) = client.pn().map(|j| j.to_non_ad().to_string()) {
        let avatars_dir = {
            let mut guard = state.inner.lock().await;
            guard.avatar_cache.insert(own_jid.clone(), Some(uri.clone()));
            guard.avatars_dir.clone()
        };
        let disk_path = avatars_dir.join(sanitize_avatar_filename(&own_jid));
        let save_bytes = bytes;
        tokio::task::spawn_blocking(move || {
            let _ = std::fs::create_dir_all(&avatars_dir);
            let _ = std::fs::write(&disk_path, &save_bytes);
        });
        let _ = app.emit("wa:avatar-invalidated", own_jid);
    }
    Ok(uri)
}

#[tauri::command]
async fn remove_profile_picture(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент не подключён".to_string())?;
    client
        .profile()
        .remove_profile_picture()
        .await
        .map_err(|e| format!("Не удалось удалить фото профиля: {e}"))?;

    if let Some(own_jid) = client.pn().map(|j| j.to_non_ad().to_string()) {
        let disk_path = {
            let mut guard = state.inner.lock().await;
            guard.avatar_cache.insert(own_jid.clone(), None);
            guard.avatars_dir.join(sanitize_avatar_filename(&own_jid))
        };
        let _ = std::fs::remove_file(disk_path);
        let _ = app.emit("wa:avatar-invalidated", own_jid);
    }
    Ok(())
}

#[tauri::command]
async fn get_chat_messages(
    state: State<'_, AppState>,
    chat_jid: String,
) -> Result<Vec<UiMessage>, String> {
    let guard = state.inner.lock().await;
    Ok(guard.messages.get(&chat_jid).cloned().unwrap_or_default())
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
async fn send_message(
    app: AppHandle,
    state: State<'_, AppState>,
    to: String,
    text: String,
    reply_to_id: Option<String>,
    reply_to_sender: Option<String>,
    reply_to_text: Option<String>,
    mention_jids: Option<Vec<String>>,
) -> Result<UiMessage, String> {
    let trimmed_text = text.trim();
    if trimmed_text.is_empty() {
        return Err("Сообщение не может быть пустым".to_string());
    }

    let (client, hide_online) = {
        let guard = state.inner.lock().await;
        (guard.client.clone(), guard.ghost.hide_online)
    };
    let client = client.ok_or_else(|| "Клиент WhatsApp не запущен".to_string())?;

    if !client.is_logged_in() {
        return Err("Сначала выполните вход в WhatsApp".to_string());
    }

    let target_jid_str = if to.contains('@') {
        to.trim().to_string()
    } else {
        let digits = sanitize_phone_number(&to)?;
        format!("{digits}@s.whatsapp.net")
    };

    let target_jid: Jid = target_jid_str
        .parse()
        .map_err(|e| format!("Некорректный JID получателя ({target_jid_str}): {e}"))?;

    let mentions = mention_jids.unwrap_or_default();
    let wa_msg = if let Some(ref stanza_id) = reply_to_id {
        let q_text = reply_to_text.clone().unwrap_or_default();
        let ctx = wa::ContextInfo {
            stanza_id: Some(stanza_id.clone()),
            participant: reply_to_sender.clone(),
            quoted_message: MessageField::some(wa::Message::text(q_text)),
            mentioned_jid: mentions.clone(),
            ..Default::default()
        };
        wa::Message::text_with_context(trimmed_text, ctx)
    } else if !mentions.is_empty() {
        let ctx = wa::ContextInfo {
            mentioned_jid: mentions,
            ..Default::default()
        };
        wa::Message::text_with_context(trimmed_text, ctx)
    } else {
        wa::Message::text(trimmed_text)
    };

    let send_res = client
        .send_message(target_jid, wa_msg)
        .await
        .map_err(|e| format!("Ошибка отправки сообщения: {e}"))?;

    let chat_name_for_quote = {
        state
            .inner
            .lock()
            .await
            .chats
            .get(&target_jid_str)
            .map(|c| c.name.clone())
    };
    let chat_user = target_jid_str.split('@').next().unwrap_or("").to_string();
    let is_group_target = target_jid_str.ends_with("@g.us");
    let quoted_sender = reply_to_sender.as_deref().map(|p| {
        format_quote_label(
            p,
            &chat_user,
            is_group_target,
            chat_name_for_quote.as_deref(),
            None,
        )
    });

    let ui_msg = UiMessage {
        id: send_res.message_id,
        chat_jid: target_jid_str.clone(),
        sender: client
            .pn()
            .map(|j| j.to_string())
            .unwrap_or_else(|| "me".to_string()),
        sender_name: "Вы".to_string(),
        from_me: true,
        text: trimmed_text.to_string(),
        timestamp: Utc::now().timestamp(),
        quoted_sender,
        quoted_text: reply_to_text,
        status: 1,
        media: None,
        reactions: Vec::new(),
        starred: false,
        edited: false,
        deleted: false,
        view_once: false,
        sender_phone: None,
        revoked_by_peer: false,
    };

    let msg_id_sent = ui_msg.id.clone();
    let (ui_msg, chats, (path, cache)) = {
        let mut guard = state.inner.lock().await;
        guard.upsert_message(ui_msg.clone(), None);
        let stored = guard
            .messages
            .get(&target_jid_str)
            .and_then(|list| list.iter().find(|m| m.id == msg_id_sent))
            .cloned()
            .unwrap_or(ui_msg);
        (stored, guard.sorted_chats(), guard.persist_cache_snapshot())
    };

    let _ = app.emit("wa:message", ui_msg.clone());
    let _ = app.emit("wa:chats-updated", chats);
    spawn_persist_cache(path, cache);

    if hide_online {
        let c = client.clone();
        tokio::spawn(async move {
            let _ = c.presence().set_unavailable().await;
        });
    }

    Ok(ui_msg)
}

#[tauri::command]
async fn react_message(
    app: AppHandle,
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
    emoji: String,
) -> Result<UiMessage, String> {
    let (client, target_msg) = {
        let guard = state.inner.lock().await;
        let c = guard
            .client
            .clone()
            .ok_or_else(|| "Клиент не подключён".to_string())?;
        let m = guard
            .messages
            .get(&chat_jid)
            .and_then(|list| list.iter().find(|m| m.id == msg_id))
            .cloned()
            .ok_or_else(|| "Сообщение не найдено".to_string())?;
        (c, m)
    };

    let parsed_chat: Jid = chat_jid
        .parse()
        .map_err(|e| format!("Некорректный JID чата: {e}"))?;
    let is_group = chat_jid.ends_with("@g.us");
    let key = wa::MessageKey {
        remote_jid: Some(chat_jid.clone()),
        from_me: Some(target_msg.from_me),
        id: Some(msg_id.clone()),
        participant: if is_group {
            Some(target_msg.sender.clone())
        } else {
            None
        },
    };

    let already_same = target_msg
        .reactions
        .iter()
        .any(|r| r.sender == "me" && r.emoji == emoji);
    let send_emoji = if already_same { "" } else { emoji.as_str() };

    client
        .send_reaction(parsed_chat, key, send_emoji)
        .await
        .map_err(|e| format!("Не удалось отправить реакцию: {e}"))?;

    let (updated, (path, cache)) = {
        let mut guard = state.inner.lock().await;
        let updated = guard
            .messages
            .get_mut(&chat_jid)
            .and_then(|list| list.iter_mut().find(|m| m.id == msg_id))
            .map(|m| {
                m.reactions.retain(|r| r.sender != "me");
                if !send_emoji.is_empty() {
                    m.reactions.push(ReactionItem {
                        emoji: send_emoji.to_string(),
                        sender: "me".to_string(),
                    });
                }
                m.clone()
            })
            .ok_or_else(|| "Сообщение не найдено".to_string())?;
        (updated, guard.persist_cache_snapshot())
    };

    let _ = app.emit("wa:message-updated", updated.clone());
    spawn_persist_cache(path, cache);
    Ok(updated)
}

#[tauri::command]
async fn edit_message_text(
    app: AppHandle,
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
    new_text: String,
) -> Result<UiMessage, String> {
    let trimmed = new_text.trim();
    if trimmed.is_empty() {
        return Err("Текст не может быть пустым".to_string());
    }
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент не подключён".to_string())?;
    let parsed_chat: Jid = chat_jid
        .parse()
        .map_err(|e| format!("Некорректный JID чата: {e}"))?;

    client
        .edit_message(parsed_chat, msg_id.clone(), wa::Message::text(trimmed))
        .await
        .map_err(|e| format!("Не удалось отредактировать сообщение: {e}"))?;

    let (updated, (path, cache)) = {
        let mut guard = state.inner.lock().await;
        let updated = guard
            .messages
            .get_mut(&chat_jid)
            .and_then(|list| list.iter_mut().find(|m| m.id == msg_id))
            .map(|m| {
                m.text = trimmed.to_string();
                m.edited = true;
                m.clone()
            })
            .ok_or_else(|| "Сообщение не найдено".to_string())?;
        (updated, guard.persist_cache_snapshot())
    };

    let _ = app.emit("wa:message-updated", updated.clone());
    spawn_persist_cache(path, cache);
    Ok(updated)
}

#[tauri::command]
async fn delete_message(
    app: AppHandle,
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
    for_everyone: bool,
) -> Result<(), String> {
    if for_everyone {
        let client = { state.inner.lock().await.client.clone() }
            .ok_or_else(|| "Клиент не подключён".to_string())?;
        let parsed_chat: Jid = chat_jid
            .parse()
            .map_err(|e| format!("Некорректный JID чата: {e}"))?;
        client
            .revoke_message(parsed_chat, msg_id.clone(), RevokeType::Sender)
            .await
            .map_err(|e| format!("Не удалось удалить сообщение у всех: {e}"))?;

        let (updated, (path, cache)) = {
            let mut guard = state.inner.lock().await;
            let updated = guard
                .messages
                .get_mut(&chat_jid)
                .and_then(|list| list.iter_mut().find(|m| m.id == msg_id))
                .map(|m| {
                    m.text = "Данное сообщение удалено".to_string();
                    m.media = None;
                    m.reactions.clear();
                    m.deleted = true;
                    m.clone()
                });
            (updated, guard.persist_cache_snapshot())
        };
        if let Some(u) = updated {
            let _ = app.emit("wa:message-updated", u);
        }
        spawn_persist_cache(path, cache);
    } else {
        let (path, cache) = {
            let mut guard = state.inner.lock().await;
            if let Some(list) = guard.messages.get_mut(&chat_jid) {
                list.retain(|m| m.id != msg_id);
            }
            guard.persist_cache_snapshot()
        };
        let _ = app.emit(
            "wa:message-deleted",
            serde_json::json!({ "chat_jid": chat_jid, "id": msg_id }),
        );
        spawn_persist_cache(path, cache);
    }
    Ok(())
}

#[tauri::command]
async fn pin_message(
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
) -> Result<(), String> {
    let (client, target_msg) = {
        let guard = state.inner.lock().await;
        let c = guard
            .client
            .clone()
            .ok_or_else(|| "Клиент не подключён".to_string())?;
        let m = guard
            .messages
            .get(&chat_jid)
            .and_then(|list| list.iter().find(|m| m.id == msg_id))
            .cloned()
            .ok_or_else(|| "Сообщение не найдено".to_string())?;
        (c, m)
    };
    let parsed_chat: Jid = chat_jid
        .parse()
        .map_err(|e| format!("Некорректный JID чата: {e}"))?;
    let is_group = chat_jid.ends_with("@g.us");
    let key = wa::MessageKey {
        remote_jid: Some(chat_jid),
        from_me: Some(target_msg.from_me),
        id: Some(msg_id),
        participant: if is_group {
            Some(target_msg.sender)
        } else {
            None
        },
    };
    client
        .pin_message(parsed_chat, key, PinDuration::Days7)
        .await
        .map_err(|e| format!("Не удалось закрепить сообщение: {e}"))
}

#[tauri::command]
async fn toggle_star_message(
    app: AppHandle,
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
) -> Result<UiMessage, String> {
    let (updated, (path, cache)) = {
        let mut guard = state.inner.lock().await;
        let updated = guard
            .messages
            .get_mut(&chat_jid)
            .and_then(|list| list.iter_mut().find(|m| m.id == msg_id))
            .map(|m| {
                m.starred = !m.starred;
                m.clone()
            })
            .ok_or_else(|| "Сообщение не найдено".to_string())?;
        (updated, guard.persist_cache_snapshot())
    };
    let _ = app.emit("wa:message-updated", updated.clone());
    spawn_persist_cache(path, cache);
    Ok(updated)
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
async fn send_media(
    app: AppHandle,
    state: State<'_, AppState>,
    to: String,
    kind: String,
    base64_data: String,
    mimetype: String,
    file_name: Option<String>,
    caption: Option<String>,
    duration_secs: Option<u32>,
) -> Result<UiMessage, String> {
    let bytes = base64_decode(&base64_data)?;
    if bytes.is_empty() {
        return Err("Файл пустой".to_string());
    }

    let (client, media_dir, hide_online) = {
        let guard = state.inner.lock().await;
        let c = guard
            .client
            .clone()
            .ok_or_else(|| "Клиент WhatsApp не запущен".to_string())?;
        (c, guard.media_dir.clone(), guard.ghost.hide_online)
    };

    if !client.is_logged_in() {
        return Err("Сначала выполните вход в WhatsApp".to_string());
    }

    let target_jid_str = if to.contains('@') {
        to.trim().to_string()
    } else {
        let digits = sanitize_phone_number(&to)?;
        format!("{digits}@s.whatsapp.net")
    };

    let target_jid: Jid = target_jid_str
        .parse()
        .map_err(|e| format!("Некорректный JID получателя ({target_jid_str}): {e}"))?;

    let media_type = match kind.as_str() {
        "image" => MediaType::Image,
        "video" => MediaType::Video,
        "audio" | "voice" => MediaType::Audio,
        _ => MediaType::Document,
    };

    let clean_caption = caption
        .as_ref()
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty());

    let file_size = bytes.len() as u64;
    let upload_res = client
        .upload(bytes.clone(), media_type, UploadOptions::new())
        .await
        .map_err(|e| format!("Ошибка загрузки медиа на сервер WhatsApp: {e}"))?;

    let attach = MediaAttachment {
        kind: kind.clone(),
        mimetype: mimetype.clone(),
        file_name: file_name.clone(),
        file_size: Some(file_size),
        duration_secs,
        direct_path: Some(upload_res.direct_path.clone()),
        media_key: Some(base64_encode(&upload_res.media_key)),
        file_sha256: Some(base64_encode(&upload_res.file_sha256)),
        file_enc_sha256: Some(base64_encode(&upload_res.file_enc_sha256)),
        thumbnail_data_uri: None,
    };

    let wa_msg = match kind.as_str() {
        "image" => media::image_message(
            upload_res,
            ImageOptions {
                caption: clean_caption.clone(),
                mimetype: Some(mimetype.clone()),
                ..Default::default()
            },
        ),
        "video" => media::video_message(
            upload_res,
            VideoOptions {
                caption: clean_caption.clone(),
                mimetype: Some(mimetype.clone()),
                duration_seconds: duration_secs,
                ..Default::default()
            },
        ),
        "voice" => media::audio_message(
            upload_res,
            AudioOptions {
                mimetype: Some(mimetype.clone()),
                duration_seconds: duration_secs,
                ptt: Some(true),
                ..Default::default()
            },
        ),
        "audio" => media::audio_message(
            upload_res,
            AudioOptions {
                mimetype: Some(mimetype.clone()),
                duration_seconds: duration_secs,
                ptt: Some(false),
                ..Default::default()
            },
        ),
        _ => media::document_message(
            upload_res,
            DocumentOptions {
                mimetype: Some(mimetype.clone()),
                file_name: file_name.clone(),
                title: file_name.clone(),
                caption: clean_caption.clone(),
                ..Default::default()
            },
        ),
    };

    let send_res = client
        .send_message(target_jid, wa_msg)
        .await
        .map_err(|e| format!("Ошибка отправки медиа-сообщения: {e}"))?;

    let msg_id = send_res.message_id;
    let disk_file = media_dir.join(sanitize_avatar_filename(&msg_id));
    tokio::task::spawn_blocking(move || {
        let _ = std::fs::create_dir_all(&media_dir);
        let _ = std::fs::write(&disk_file, &bytes);
    });

    let display_text = match clean_caption {
        Some(c) => c,
        None => match kind.as_str() {
            "image" => "[Изображение]".to_string(),
            "video" => "[Видео]".to_string(),
            "voice" => "[Голосовое сообщение]".to_string(),
            "audio" => "[Аудио]".to_string(),
            _ => file_name
                .as_deref()
                .map(|n| format!("[Документ] {n}"))
                .unwrap_or_else(|| "[Документ]".to_string()),
        },
    };

    let ui_msg = UiMessage {
        id: msg_id,
        chat_jid: target_jid_str.clone(),
        sender: client
            .pn()
            .map(|j| j.to_string())
            .unwrap_or_else(|| "me".to_string()),
        sender_name: "Вы".to_string(),
        from_me: true,
        text: display_text,
        timestamp: Utc::now().timestamp(),
        quoted_sender: None,
        quoted_text: None,
        status: 1,
        media: Some(attach),
        reactions: Vec::new(),
        starred: false,
        edited: false,
        deleted: false,
        view_once: false,
        sender_phone: None,
        revoked_by_peer: false,
    };

    let msg_id_sent = ui_msg.id.clone();
    let (ui_msg, chats, (path, cache)) = {
        let mut guard = state.inner.lock().await;
        guard.upsert_message(ui_msg.clone(), None);
        let stored = guard
            .messages
            .get(&target_jid_str)
            .and_then(|list| list.iter().find(|m| m.id == msg_id_sent))
            .cloned()
            .unwrap_or(ui_msg);
        (stored, guard.sorted_chats(), guard.persist_cache_snapshot())
    };

    let _ = app.emit("wa:message", ui_msg.clone());
    let _ = app.emit("wa:chats-updated", chats);
    spawn_persist_cache(path, cache);

    if hide_online {
        let c = client.clone();
        tokio::spawn(async move {
            let _ = c.presence().set_unavailable().await;
        });
    }

    Ok(ui_msg)
}

#[tauri::command]
async fn get_media_data(
    state: State<'_, AppState>,
    chat_jid: String,
    msg_id: String,
) -> Result<String, String> {
    let (client_opt, media_dir, attach) = {
        let guard = state.inner.lock().await;
        let att = guard
            .messages
            .get(&chat_jid)
            .and_then(|list| list.iter().find(|m| m.id == msg_id))
            .and_then(|m| m.media.clone())
            .ok_or_else(|| "Медиа-вложение не найдено".to_string())?;
        (guard.client.clone(), guard.media_dir.clone(), att)
    };

    let disk_file = media_dir.join(sanitize_avatar_filename(&msg_id));
    if disk_file.exists() {
        let path_clone = disk_file.clone();
        if let Ok(Ok(bytes)) = tokio::task::spawn_blocking(move || std::fs::read(path_clone)).await
            && !bytes.is_empty()
        {
            return Ok(format!(
                "data:{};base64,{}",
                attach.mimetype,
                base64_encode(&bytes)
            ));
        }
    }

    let client = client_opt.ok_or_else(|| "Клиент не подключён".to_string())?;
    if !client.is_logged_in() {
        return Err("Клиент ещё не авторизован".to_string());
    }

    let direct_path = attach
        .direct_path
        .ok_or_else(|| "Отсутствует direct_path для скачивания медиа".to_string())?;
    let media_key = base64_decode(
        attach
            .media_key
            .as_deref()
            .ok_or_else(|| "Отсутствует media_key".to_string())?,
    )?;
    let file_sha256 = base64_decode(
        attach
            .file_sha256
            .as_deref()
            .ok_or_else(|| "Отсутствует file_sha256".to_string())?,
    )?;
    let file_enc_sha256 = base64_decode(
        attach
            .file_enc_sha256
            .as_deref()
            .ok_or_else(|| "Отсутствует file_enc_sha256".to_string())?,
    )?;
    let media_type = match attach.kind.as_str() {
        "image" => MediaType::Image,
        "video" => MediaType::Video,
        "audio" | "voice" => MediaType::Audio,
        "sticker" => MediaType::Sticker,
        _ => MediaType::Document,
    };

    let params = DownloadParams::encrypted(
        direct_path,
        &media_key,
        &file_sha256,
        &file_enc_sha256,
        attach.file_size.unwrap_or(0),
        media_type,
    );

    let bytes = client
        .download(&params)
        .await
        .map_err(|e| format!("Ошибка скачивания медиа: {e}"))?;

    let uri = format!("data:{};base64,{}", attach.mimetype, base64_encode(&bytes));
    tokio::task::spawn_blocking(move || {
        let _ = std::fs::create_dir_all(&media_dir);
        let _ = std::fs::write(&disk_file, &bytes);
    });

    Ok(uri)
}

#[tauri::command]
async fn reconnect(app: AppHandle, state: State<'_, AppState>) -> Result<AppSnapshot, String> {
    emit_log(&app, &state.inner, "info", "Переподключение к WhatsApp...").await;
    let old_handle = {
        let mut guard = state.inner.lock().await;
        guard.client = None;
        guard.qr = None;
        guard.pair_code = None;
        guard.bot_handle.take()
    };
    if let Some(handle) = old_handle {
        handle.shutdown().await;
    }
    ensure_bot_started(&app, &state.inner).await?;
    let guard = state.inner.lock().await;
    Ok(guard.snapshot())
}

#[tauri::command]
async fn logout_and_reset(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<AppSnapshot, String> {
    emit_log(
        &app,
        &state.inner,
        "warn",
        "Выход из аккаунта и сброс локальной сессии...",
    )
    .await;

    let (old_client, old_handle, session_path, cache_path, push_names_path, avatars_dir) = {
        let mut guard = state.inner.lock().await;
        let c = guard.client.take();
        let h = guard.bot_handle.take();
        guard.qr = None;
        guard.pair_code = None;
        guard.account = None;
        guard.chats.clear();
        guard.messages.clear();
        guard.push_names.clear();
        guard.avatar_cache.clear();
        (
            c,
            h,
            guard.session_path.clone(),
            guard.cache_path.clone(),
            guard.push_names_path.clone(),
            guard.avatars_dir.clone(),
        )
    };

    if let Some(client) = old_client
        && client.is_logged_in()
    {
        client.logout().await;
    }
    if let Some(handle) = old_handle {
        handle.shutdown().await;
    }

    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", session_path.display(), suffix));
        if p.exists() {
            let _ = std::fs::remove_file(&p);
        }
    }
    let _ = std::fs::remove_file(&cache_path);
    let _ = std::fs::remove_file(&push_names_path);
    let _ = std::fs::remove_dir_all(&avatars_dir);

    let _ = app.emit("wa:chats-updated", Vec::<ChatSummary>::new());
    set_status(
        &app,
        &state.inner,
        ConnectionStatus::Idle,
        Some("Сессия очищена. Подключаемся заново...".to_string()),
    )
    .await;

    ensure_bot_started(&app, &state.inner).await?;
    let guard = state.inner.lock().await;
    Ok(guard.snapshot())
}

#[tauri::command]
async fn get_ghost_config(state: State<'_, AppState>) -> Result<GhostConfig, String> {
    Ok(state.inner.lock().await.ghost.clone())
}

#[tauri::command]
async fn save_ghost_config(
    state: State<'_, AppState>,
    config: GhostConfig,
) -> Result<GhostConfig, String> {
    let (path, client_opt) = {
        let mut guard = state.inner.lock().await;
        guard.ghost = config.clone();
        (guard.ghost_path.clone(), guard.client.clone())
    };
    save_ghost_config_sync(&path, &config);

    if let Some(client) = client_opt
        && client.is_logged_in()
    {
        if config.hide_online {
            let _ = client.presence().set_unavailable().await;
        } else {
            let _ = client.presence().set_available().await;
        }
    }
    Ok(config)
}

#[tauri::command]
async fn get_deleted_archive(
    state: State<'_, AppState>,
) -> Result<Vec<DeletedMessageRecord>, String> {
    Ok(state.inner.lock().await.deleted_archive.clone())
}

#[tauri::command]
async fn clear_deleted_archive(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    let (path, empty) = {
        let mut guard = state.inner.lock().await;
        guard.deleted_archive.clear();
        (
            guard.archive_path.clone(),
            Vec::<DeletedMessageRecord>::new(),
        )
    };
    tokio::task::spawn_blocking(move || save_deleted_archive_sync(&path, &empty));
    let _ = app.emit("wa:archive-cleared", ());
    Ok(())
}

#[tauri::command]
async fn broadcast_send(
    app: AppHandle,
    state: State<'_, AppState>,
    targets: Vec<String>,
    text: String,
) -> Result<Vec<BroadcastResult>, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("Текст рассылки пустой".to_string());
    }
    let client = { state.inner.lock().await.client.clone() }
        .ok_or_else(|| "Клиент WhatsApp не запущен".to_string())?;
    if !client.is_logged_in() {
        return Err("Сначала выполните вход в WhatsApp".to_string());
    }
    let mut results = Vec::new();
    for target in &targets {
        let target_jid_str = if target.contains('@') {
            target.trim().to_string()
        } else {
            match sanitize_phone_number(target) {
                Ok(d) => format!("{d}@s.whatsapp.net"),
                Err(e) => {
                    results.push(BroadcastResult {
                        target: target.clone(),
                        ok: false,
                        error: Some(e),
                    });
                    continue;
                }
            }
        };
        let parsed = match target_jid_str.parse::<Jid>() {
            Ok(j) => j,
            Err(e) => {
                results.push(BroadcastResult {
                    target: target.clone(),
                    ok: false,
                    error: Some(format!("Некорректный JID: {e}")),
                });
                continue;
            }
        };
        match client.send_message(parsed, wa::Message::text(trimmed)).await {
            Ok(send_res) => {
                let ui_msg = UiMessage {
                    id: send_res.message_id,
                    chat_jid: target_jid_str.clone(),
                    sender: client
                        .pn()
                        .map(|j| j.to_string())
                        .unwrap_or_else(|| "me".to_string()),
                    sender_name: "Вы".to_string(),
                    from_me: true,
                    text: trimmed.to_string(),
                    timestamp: Utc::now().timestamp(),
                    quoted_sender: None,
                    quoted_text: None,
                    status: 1,
                    media: None,
                    reactions: Vec::new(),
                    starred: false,
                    edited: false,
                    deleted: false,
                    view_once: false,
                    sender_phone: None,
                    revoked_by_peer: false,
                };
                let (chats, (path, cache)) = {
                    let mut guard = state.inner.lock().await;
                    guard.upsert_message(ui_msg.clone(), None);
                    (guard.sorted_chats(), guard.persist_cache_snapshot())
                };
                let _ = app.emit("wa:message", ui_msg);
                let _ = app.emit("wa:chats-updated", chats);
                spawn_persist_cache(path, cache);
                results.push(BroadcastResult {
                    target: target.clone(),
                    ok: true,
                    error: None,
                });
            }
            Err(e) => {
                results.push(BroadcastResult {
                    target: target.clone(),
                    ok: false,
                    error: Some(format!("Ошибка отправки: {e}")),
                });
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(results)
}

#[tauri::command]
async fn search_all_messages(
    state: State<'_, AppState>,
    query: String,
) -> Result<Vec<SearchHit>, String> {
    let q = query.trim().to_lowercase();
    if q.len() < 2 {
        return Ok(Vec::new());
    }
    let guard = state.inner.lock().await;
    let mut hits: Vec<SearchHit> = Vec::new();
    for (chat_jid, msgs) in guard.messages.iter() {
        let chat_name = guard
            .chats
            .get(chat_jid)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| format_jid_label(chat_jid));
        for m in msgs.iter().rev() {
            if m.text.to_lowercase().contains(&q) {
                hits.push(SearchHit {
                    chat_jid: chat_jid.clone(),
                    chat_name: chat_name.clone(),
                    msg_id: m.id.clone(),
                    sender_name: if m.from_me {
                        "Вы".to_string()
                    } else {
                        m.sender_name.clone()
                    },
                    from_me: m.from_me,
                    text: m.text.clone(),
                    timestamp: m.timestamp,
                    has_media: m.media.is_some(),
                });
                if hits.len() >= 200 {
                    return Ok(hits);
                }
            }
        }
    }
    hits.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
    Ok(hits)
}

#[tauri::command]
async fn export_chat(
    state: State<'_, AppState>,
    chat_jid: String,
    format: String,
) -> Result<String, String> {
    let (msgs, chat_name, exports_dir) = {
        let guard = state.inner.lock().await;
        let name = guard
            .chats
            .get(&chat_jid)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| format_jid_label(&chat_jid));
        (
            guard.messages.get(&chat_jid).cloned().unwrap_or_default(),
            name,
            guard.exports_dir.clone(),
        )
    };
    if msgs.is_empty() {
        return Err("В чате нет сообщений для экспорта".to_string());
    }
    std::fs::create_dir_all(&exports_dir)
        .map_err(|e| format!("Не удалось создать папку экспорта: {e}"))?;
    let stamp = Utc::now().format("%Y%m%d_%H%M%S");
    let safe_name: String = chat_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == ' ' { c } else { '_' })
        .collect();
    let safe_name = safe_name.trim().replace(' ', "_");
    let path = if format == "json" {
        exports_dir.join(format!("chat_{safe_name}_{stamp}.json"))
    } else {
        exports_dir.join(format!("chat_{safe_name}_{stamp}.txt"))
    };
    if format == "json" {
        let json = serde_json::to_vec_pretty(&msgs).map_err(|e| e.to_string())?;
        std::fs::write(&path, json).map_err(|e| format!("Ошибка записи файла: {e}"))?;
    } else {
        let mut out = String::new();
        out.push_str(&format!("Чат: {chat_name} ({chat_jid})\n"));
        out.push_str(&format!(
            "Экспортировано: {}\n",
            Utc::now().format("%d.%m.%Y %H:%M:%S")
        ));
        out.push_str(&format!("Сообщений: {}\n", msgs.len()));
        out.push_str(&"=".repeat(50));
        out.push('\n');
        for m in &msgs {
            let time = whatsapp_rust::chrono::DateTime::from_timestamp(m.timestamp, 0)
                .map(|d| d.format("%d.%m.%Y %H:%M:%S").to_string())
                .unwrap_or_else(|| m.timestamp.to_string());
            let author = if m.from_me {
                "Вы".to_string()
            } else {
                m.sender_name.clone()
            };
            let mut line = format!("[{time}] {author}: {}", m.text);
            if m.media.is_some() {
                line.push_str(" [медиа]");
            }
            if !m.reactions.is_empty() {
                let rx: Vec<String> = m.reactions.iter().map(|r| r.emoji.clone()).collect();
                line.push_str(&format!(" [реакции: {}]", rx.join("")));
            }
            if m.deleted || m.revoked_by_peer {
                line.push_str(" [удалено собеседником]");
            }
            out.push_str(&line);
            out.push('\n');
        }
        std::fs::write(&path, out).map_err(|e| format!("Ошибка записи файла: {e}"))?;
    }
    Ok(path.display().to_string())
}

#[tauri::command]
async fn get_group_participants(
    state: State<'_, AppState>,
    chat_jid: String,
) -> Result<Vec<GroupParticipant>, String> {
    let (client, names_from_msgs) = {
        let guard = state.inner.lock().await;
        let names = guard
            .messages
            .get(&chat_jid)
            .map(|list| {
                let mut map: HashMap<String, String> = HashMap::new();
                for m in list {
                    if !m.from_me && !m.sender_name.is_empty() {
                        map.insert(m.sender.clone(), m.sender_name.clone());
                    }
                }
                map
            })
            .unwrap_or_default();
        (guard.client.clone(), names)
    };
    let client = client.ok_or_else(|| "Клиент не подключён".to_string())?;
    let parsed = chat_jid
        .parse::<Jid>()
        .map_err(|e| format!("Некорректный JID чата: {e}"))?;
    let meta = client
        .groups()
        .get_metadata(&parsed)
        .await
        .map_err(|e| format!("Не удалось получить участников: {e}"))?;
    let mut out = Vec::new();
    for p in &meta.participants {
        let jid_str = p.jid.to_non_ad().to_string();
        let name = names_from_msgs
            .get(&jid_str)
            .cloned()
            .unwrap_or_else(|| format_jid_label(&jid_str));
        out.push(GroupParticipant { jid: jid_str, name });
    }
    Ok(out)
}

#[tauri::command]
async fn get_lock_state(state: State<'_, AppState>) -> Result<bool, String> {
    let path = { state.inner.lock().await.security_path.clone() };
    Ok(load_app_security(&path).password_hash.is_some())
}

#[tauri::command]
async fn verify_password(state: State<'_, AppState>, password: String) -> Result<bool, String> {
    let path = { state.inner.lock().await.security_path.clone() };
    let security = load_app_security(&path);
    Ok(security
        .password_hash
        .map(|h| h == sha256_hex(&password))
        .unwrap_or(true))
}

#[tauri::command]
async fn set_password(state: State<'_, AppState>, password: Option<String>) -> Result<(), String> {
    let path = { state.inner.lock().await.security_path.clone() };
    let mut security = load_app_security(&path);
    match password {
        Some(p) if p.trim().chars().count() >= 4 => {
            security.password_hash = Some(sha256_hex(p.trim()));
        }
        Some(_) => return Err("Пароль слишком короткий (минимум 4 символа)".to_string()),
        None => security.password_hash = None,
    }
    save_app_security_sync(&path, &security);
    Ok(())
}

#[tauri::command]
async fn set_active_chat(state: State<'_, AppState>, chat_jid: Option<String>) -> Result<(), String> {
    state.inner.lock().await.active_chat =
        chat_jid.filter(|s| !s.trim().is_empty());
    Ok(())
}

#[tauri::command]
async fn mark_chat_read(
    app: AppHandle,
    state: State<'_, AppState>,
    chat_jid: String,
) -> Result<(), String> {
    let (client_opt, hide_read, hide_online, ids_to_mark, chats_updated, persist) = {
        let mut guard = state.inner.lock().await;
        let hide = guard.ghost.hide_read_receipts || guard.ghost.hide_delivery;
        let mut changed = false;
        if let Some(chat) = guard.chats.get_mut(&chat_jid)
            && chat.unread_count > 0
        {
            chat.unread_count = 0;
            changed = true;
        }
        let ids: Vec<String> = guard
            .messages
            .get(&chat_jid)
            .map(|list| {
                list.iter()
                    .rev()
                    .filter(|m| !m.from_me)
                    .take(15)
                    .map(|m| m.id.clone())
                    .collect()
            })
            .unwrap_or_default();
        let chats_upd = if changed {
            Some(guard.sorted_chats())
        } else {
            None
        };
        let pers = if changed {
            Some(guard.persist_cache_snapshot())
        } else {
            None
        };
        (guard.client.clone(), hide, guard.ghost.hide_online, ids, chats_upd, pers)
    };

    if let Some(chats) = chats_updated {
        let _ = app.emit("wa:chats-updated", chats);
    }
    if let Some((path, cache)) = persist {
        spawn_persist_cache(path, cache);
    }

    if !hide_read
        && !ids_to_mark.is_empty()
        && let Some(client) = client_opt
        && client.is_logged_in()
        && let Ok(parsed_chat) = chat_jid.parse::<Jid>()
    {
        let id_refs: Vec<&str> = ids_to_mark.iter().map(|s| s.as_str()).collect();
        let _ = client.mark_as_read(&parsed_chat, None, &id_refs).await;

        if hide_online {
            let _ = client.presence().set_unavailable().await;
        }
    }
    Ok(())
}

#[tauri::command]
async fn load_settings(state: State<'_, AppState>) -> Result<Option<String>, String> {
    let path = { state.inner.lock().await.data_dir.join("ui_settings.json") };
    if !path.exists() {
        return Ok(None);
    }
    Ok(std::fs::read_to_string(path).ok())
}

#[tauri::command]
async fn save_settings(state: State<'_, AppState>, json: String) -> Result<(), String> {
    let path = { state.inner.lock().await.data_dir.join("ui_settings.json") };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    std::fs::write(path, json).map_err(|e| format!("Ошибка сохранения настроек: {e}"))
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .setup(|app| {
            if cfg!(debug_assertions) {
                app.handle().plugin(
                    tauri_plugin_log::Builder::default()
                        .level(log::LevelFilter::Info)
                        .build(),
                )?;
            }
            app.handle()
                .plugin(tauri_plugin_notification::init())?;

            let data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

            app.manage(AppState {
                inner: Arc::new(Mutex::new(InnerState::new(data_dir))),
            });

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            get_state,
            start_whatsapp,
            request_pair_code,
            cancel_pair_code,
            get_avatar,
            get_my_profile,
            update_push_name,
            update_about,
            update_profile_picture,
            remove_profile_picture,
            get_chat_messages,
            send_message,
            react_message,
            edit_message_text,
            delete_message,
            pin_message,
            toggle_star_message,
            send_media,
            get_media_data,
            reconnect,
            logout_and_reset,
            load_settings,
            save_settings,
            get_ghost_config,
            save_ghost_config,
            set_active_chat,
            mark_chat_read,
            get_deleted_archive,
            clear_deleted_archive,
            broadcast_send,
            search_all_messages,
            export_chat,
            get_group_participants,
            get_lock_state,
            verify_password,
            set_password
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|app_handle, event| {

            if matches!(
                event,
                tauri::RunEvent::Exit | tauri::RunEvent::ExitRequested { .. }
            ) {
                let state = app_handle.state::<AppState>();
                let (cache_path, cache, ghost_path, ghost, push_path, push_map, archive_path, archive) =
                    tauri::async_runtime::block_on(async {
                        let guard = state.inner.lock().await;
                        let (path, cache) = guard.persist_cache_snapshot();
                        (
                            path,
                            cache,
                            guard.ghost_path.clone(),
                            guard.ghost.clone(),
                            guard.push_names_path.clone(),
                            guard.push_names.clone(),
                            guard.archive_path.clone(),
                            guard.deleted_archive.clone(),
                        )
                    });
                save_chat_cache_sync(&cache_path, &cache);
                save_ghost_config_sync(&ghost_path, &ghost);
                save_push_names_sync(&push_path, &push_map);
                save_deleted_archive_sync(&archive_path, &archive);
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_qr_to_svg() {
        let svg = qr_to_svg("2@test-whatsapp-qr-payload").expect("QR SVG should generate");
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("fill=\"#111b21\""));
        assert!(svg.ends_with("</svg>"));
    }

    #[test]
    fn test_format_pair_code() {
        assert_eq!(format_pair_code("abcd1234"), "ABCD-1234");
        assert_eq!(format_pair_code("AB-CD 1234"), "ABCD-1234");
    }

    #[test]
    fn test_sanitize_phone_number() {
        assert_eq!(
            sanitize_phone_number("+7 (999) 123-45-67").unwrap(),
            "79991234567"
        );
        assert!(sanitize_phone_number("123").is_err());
    }

    #[test]
    fn test_base64_encode() {
        assert_eq!(base64_encode(b"hello"), "aGVsbG8=");
        assert_eq!(base64_encode(b""), "");
    }
}
