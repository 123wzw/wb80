use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileIndex {
    pub id: Option<i64>,
    pub file_path: String,
    pub file_name: String,
    pub file_size: i64,
    pub hash_sha256: String,
    pub mime_type: String,
    pub last_modified: DateTime<Utc>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanResult {
    pub total_files: usize,
    pub new_files: usize,
    pub updated_files: usize,
    pub deleted_files: usize,
    pub errors: Vec<String>,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerStatus {
    pub is_running: bool,
    pub address: String,
    pub port: u16,
    pub shared_dir: String,
    pub start_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub shared_directory: String,
    pub server_port: u16,
    pub auto_start_server: bool,
    pub auto_scan_on_start: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            shared_directory: String::new(),
            server_port: 8080,
            auto_start_server: false,
            auto_scan_on_start: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ScanProgressEvent {
    Discovering {
        found: usize,
    },
    Hashing {
        processed: usize,
        total: usize,
        current_file: String,
        percent: f64,
    },
    WritingDB {
        written: usize,
        total: usize,
        percent: f64,
    },
    Finished {
        result: ScanResult,
    },
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceiveConfig {
    pub enabled: bool,
    pub receive_dir: String,
    pub port: u16,
}

impl Default for ReceiveConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            receive_dir: String::new(),
            port: 8081,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum TransferProgressEvent {
    Started {
        file_name: String,
        file_size: u64,
        direction: String,
    },
    Progress {
        file_name: String,
        transferred: u64,
        total: u64,
        percent: f64,
        speed_mbps: f64,
    },
    Finished {
        file_name: String,
        saved_path: String,
        duration_ms: u64,
    },
    Error {
        file_name: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendFileRequest {
    pub target_host: String,
    pub target_port: u16,
    pub file_path: String,
}

