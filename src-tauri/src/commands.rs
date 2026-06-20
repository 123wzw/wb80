use crate::db::Database;
use crate::models::{FileIndex, ReceiveConfig, ScanProgressEvent, ScanResult, ServerStatus, TransferProgressEvent};
use crate::receiver::start_receiver;
use crate::scanner::{scan_directory_with_progress, ScanProgress};
use crate::sender::{check_receiver_online, send_file};
use crate::server::{get_local_ip, start_server};
use anyhow::Result;
use chrono::Utc;
use crossbeam_channel::unbounded;
use std::path::PathBuf;
use std::sync::Arc;
use tauri::{Emitter, State, Window};
use tokio::sync::Mutex as TokioMutex;

pub struct AppState {
    pub db: Arc<Database>,
    pub server_handle: TokioMutex<Option<tokio::task::JoinHandle<()>>>,
    pub shared_dir: TokioMutex<PathBuf>,
    pub server_port: TokioMutex<u16>,
    pub server_running: TokioMutex<bool>,
    pub is_scanning: TokioMutex<bool>,
    pub receiver_handle: TokioMutex<Option<tokio::task::JoinHandle<()>>>,
    pub receive_dir: TokioMutex<PathBuf>,
    pub receive_port: TokioMutex<u16>,
    pub receiver_running: TokioMutex<bool>,
}

#[tauri::command]
pub async fn select_directory(window: Window) -> Result<String, String> {
    let result = tauri::api::dialog::blocking::FileDialogBuilder::new().pick_folder(&window);

    match result {
        Some(path) => Ok(path.to_string_lossy().to_string()),
        None => Err("未选择目录".to_string()),
    }
}

#[tauri::command]
pub async fn set_shared_directory(
    path: String,
    state: State<'_, AppState>,
) -> Result<bool, String> {
    let path_buf = PathBuf::from(&path);

    if !path_buf.exists() {
        return Err("目录不存在".to_string());
    }
    if !path_buf.is_dir() {
        return Err("路径不是目录".to_string());
    }

    *state.shared_dir.lock().await = path_buf;
    Ok(true)
}

#[tauri::command]
pub async fn get_shared_directory(state: State<'_, AppState>) -> Result<String, String> {
    Ok(state.shared_dir.lock().await.to_string_lossy().to_string())
}

#[tauri::command]
pub async fn set_server_port(port: u16, state: State<'_, AppState>) -> Result<bool, String> {
    if port < 1024 || port > 65535 {
        return Err("端口号必须在 1024-65535 之间".to_string());
    }
    *state.server_port.lock().await = port;
    Ok(true)
}

#[tauri::command]
pub async fn get_server_port(state: State<'_, AppState>) -> Result<u16, String> {
    Ok(*state.server_port.lock().await)
}

fn convert_progress(p: ScanProgress) -> ScanProgressEvent {
    match p {
        ScanProgress::Discovering { found } => ScanProgressEvent::Discovering { found },
        ScanProgress::Hashing {
            processed,
            total,
            current_file,
        } => ScanProgressEvent::Hashing {
            processed,
            total,
            current_file,
            percent: if total > 0 {
                processed as f64 / total as f64 * 100.0
            } else {
                0.0
            },
        },
        ScanProgress::WritingDB { written, total } => ScanProgressEvent::WritingDB {
            written,
            total,
            percent: if total > 0 {
                written as f64 / total as f64 * 100.0
            } else {
                0.0
            },
        },
        ScanProgress::Finished(result) => ScanProgressEvent::Finished { result },
        ScanProgress::Error(message) => ScanProgressEvent::Error { message },
    }
}

#[tauri::command]
pub async fn scan_files(
    window: Window,
    state: State<'_, AppState>,
) -> Result<ScanResult, String> {
    {
        let mut scanning = state.is_scanning.lock().await;
        if *scanning {
            return Err("已有扫描任务正在进行".to_string());
        }
        *scanning = true;
    }

    let shared_dir = state.shared_dir.lock().await.clone();

    if shared_dir.as_os_str().is_empty() {
        *state.is_scanning.lock().await = false;
        return Err("请先设置共享目录".to_string());
    }

    let db = state.db.clone();
    let (tx, rx) = crate::scanner::create_scan_channel();

    let window_clone = window.clone();
    let event_task = tokio::spawn(async move {
        while let Ok(progress) = rx.recv() {
            let event = convert_progress(progress);
            let _ = window_clone.emit("scan-progress", &event);
            if let ScanProgressEvent::Finished { .. } | ScanProgressEvent::Error { .. } = &event
            {
                break;
            }
        }
    });

    let scan_result = tokio::task::spawn_blocking(move || -> Result<ScanResult, String> {
        scan_directory_with_progress(&shared_dir, &db, Some(tx)).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| format!("扫描任务失败: {}", e))?;

    let _ = event_task.await;

    *state.is_scanning.lock().await = false;

    scan_result
}

#[tauri::command]
pub async fn get_all_files(state: State<'_, AppState>) -> Result<Vec<FileIndex>, String> {
    state.db.get_all_files().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn search_files(
    query: String,
    limit: Option<i64>,
    state: State<'_, AppState>,
) -> Result<Vec<FileIndex>, String> {
    state
        .db
        .search_files(&query, limit.unwrap_or(100))
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn get_file_count(state: State<'_, AppState>) -> Result<i64, String> {
    state.db.get_file_count().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn clear_index(state: State<'_, AppState>) -> Result<usize, String> {
    state.db.clear_all().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn start_file_server(state: State<'_, AppState>) -> Result<ServerStatus, String> {
    let shared_dir = state.shared_dir.lock().await.clone();

    if shared_dir.as_os_str().is_empty() {
        return Err("请先设置共享目录".to_string());
    }

    let is_running = *state.server_running.lock().await;
    if is_running {
        return Err("服务器已在运行".to_string());
    }

    let port = *state.server_port.lock().await;
    let db = state.db.clone();

    let handle = tokio::spawn(async move {
        let _ = start_server(shared_dir.clone(), db, port).await;
    });

    *state.server_handle.lock().await = Some(handle);
    *state.server_running.lock().await = true;

    let ip = get_local_ip().unwrap_or_else(|_| "127.0.0.1".to_string());

    Ok(ServerStatus {
        is_running: true,
        address: format!("http://{}:{}", ip, port),
        port,
        shared_dir: state.shared_dir.lock().await.to_string_lossy().to_string(),
        start_time: Some(Utc::now()),
    })
}

#[tauri::command]
pub async fn stop_file_server(state: State<'_, AppState>) -> Result<bool, String> {
    let mut handle_guard = state.server_handle.lock().await;

    if let Some(handle) = handle_guard.take() {
        handle.abort();
        *state.server_running.lock().await = false;
        Ok(true)
    } else {
        Err("服务器未运行".to_string())
    }
}

#[tauri::command]
pub async fn get_server_status(state: State<'_, AppState>) -> Result<ServerStatus, String> {
    let is_running = *state.server_running.lock().await;
    let port = *state.server_port.lock().await;
    let ip = get_local_ip().unwrap_or_else(|_| "127.0.0.1".to_string());
    let shared_dir = state.shared_dir.lock().await.to_string_lossy().to_string();

    Ok(ServerStatus {
        is_running,
        address: if is_running {
            format!("http://{}:{}", ip, port)
        } else {
            String::new()
        },
        port,
        shared_dir,
        start_time: None,
    })
}

#[tauri::command]
pub async fn get_local_ip_address() -> Result<String, String> {
    get_local_ip().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn open_in_browser(url: String) -> Result<bool, String> {
    tauri::api::shell::open(&tauri::api::shell::ShellScope::default(), &url, None)
        .map(|_| true)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn set_receive_directory(
    path: String,
    state: State<'_, AppState>,
) -> Result<bool, String> {
    let path_buf = PathBuf::from(&path);
    if !path_buf.exists() {
        std::fs::create_dir_all(&path_buf).map_err(|e| e.to_string())?;
    }
    if !path_buf.is_dir() {
        return Err("路径不是目录".to_string());
    }
    *state.receive_dir.lock().await = path_buf;
    Ok(true)
}

#[tauri::command]
pub async fn get_receive_directory(state: State<'_, AppState>) -> Result<String, String> {
    Ok(state.receive_dir.lock().await.to_string_lossy().to_string())
}

#[tauri::command]
pub async fn set_receive_port(port: u16, state: State<'_, AppState>) -> Result<bool, String> {
    if port < 1024 || port > 65535 {
        return Err("端口号必须在 1024-65535 之间".to_string());
    }
    *state.receive_port.lock().await = port;
    Ok(true)
}

#[tauri::command]
pub async fn get_receive_port(state: State<'_, AppState>) -> Result<u16, String> {
    Ok(*state.receive_port.lock().await)
}

#[tauri::command]
pub async fn get_receive_config(state: State<'_, AppState>) -> Result<ReceiveConfig, String> {
    let dir = state.receive_dir.lock().await.to_string_lossy().to_string();
    let port = *state.receive_port.lock().await;
    let enabled = *state.receiver_running.lock().await;
    Ok(ReceiveConfig {
        enabled,
        receive_dir: dir,
        port,
    })
}

#[tauri::command]
pub async fn start_receiver_service(
    window: Window,
    state: State<'_, AppState>,
) -> Result<ReceiveConfig, String> {
    let receive_dir = state.receive_dir.lock().await.clone();
    if receive_dir.as_os_str().is_empty() {
        return Err("请先设置接收目录".to_string());
    }

    let is_running = *state.receiver_running.lock().await;
    if is_running {
        return Err("接收器已在运行".to_string());
    }

    let port = *state.receive_port.lock().await;
    let (tx, rx) = unbounded::<TransferProgressEvent>();

    let window_clone = window.clone();
    tokio::spawn(async move {
        while let Ok(event) = rx.recv() {
            let _ = window_clone.emit("transfer-progress", &event);
            if matches!(event, TransferProgressEvent::Error { .. }) {
                break;
            }
        }
    });

    let receive_dir_clone = receive_dir.clone();
    let handle = tokio::spawn(async move {
        let _ = start_receiver(receive_dir_clone, port, tx).await;
    });

    *state.receiver_handle.lock().await = Some(handle);
    *state.receiver_running.lock().await = true;

    Ok(ReceiveConfig {
        enabled: true,
        receive_dir: receive_dir.to_string_lossy().to_string(),
        port,
    })
}

#[tauri::command]
pub async fn stop_receiver_service(state: State<'_, AppState>) -> Result<bool, String> {
    let mut handle_guard = state.receiver_handle.lock().await;
    if let Some(handle) = handle_guard.take() {
        handle.abort();
        *state.receiver_running.lock().await = false;
        Ok(true)
    } else {
        Err("接收器未运行".to_string())
    }
}

#[tauri::command]
pub async fn send_file_to_peer(
    window: Window,
    target_host: String,
    target_port: u16,
    file_path: String,
    state: State<'_, AppState>,
) -> Result<bool, String> {
    let (tx, rx) = unbounded::<TransferProgressEvent>();

    let window_clone = window.clone();
    tokio::spawn(async move {
        while let Ok(event) = rx.recv() {
            let _ = window_clone.emit("transfer-progress", &event);
            if matches!(event, TransferProgressEvent::Finished { .. } | TransferProgressEvent::Error { .. }) {
                break;
            }
        }
    });

    let path = PathBuf::from(&file_path);
    send_file(&target_host, target_port, &path, tx)
        .await
        .map(|_| true)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn check_peer_online(host: String, port: u16) -> Result<bool, String> {
    Ok(check_receiver_online(&host, port).await)
}

#[tauri::command]
pub async fn select_file(window: Window) -> Result<String, String> {
    let result = tauri::api::dialog::blocking::FileDialogBuilder::new().pick_file(&window);
    match result {
        Some(path) => Ok(path.to_string_lossy().to_string()),
        None => Err("未选择文件".to_string()),
    }
}
