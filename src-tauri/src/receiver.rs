use anyhow::{anyhow, Result};
use axum::{
    body::Body,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use crossbeam_channel::Sender;
use futures::StreamExt;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tower_http::cors::{Any, CorsLayer};

use crate::models::TransferProgressEvent;

#[derive(Clone)]
pub struct ReceiverState {
    pub receive_dir: PathBuf,
    pub progress_tx: Sender<TransferProgressEvent>,
    pub current_file: Arc<Mutex<Option<String>>>,
}

#[derive(Debug, Deserialize)]
pub struct ReceiveQuery {
    filename: Option<String>,
}

pub async fn start_receiver(
    receive_dir: PathBuf,
    port: u16,
    progress_tx: Sender<TransferProgressEvent>,
) -> Result<()> {
    if !receive_dir.exists() {
        tokio::fs::create_dir_all(&receive_dir).await?;
    }

    let state = Arc::new(ReceiverState {
        receive_dir,
        progress_tx,
        current_file: Arc::new(Mutex::new(None)),
    });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/api/receive", post(receive_handler))
        .route("/api/receive/health", get(health_handler))
        .with_state(state)
        .layer(cors);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("文件接收器启动于 http://0.0.0.0:{}", port);

    axum::Server::bind(&addr)
        .serve(app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .map_err(|e| anyhow!("接收器错误: {}", e))?;

    Ok(())
}

async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "OK").into_response()
}

async fn receive_handler(
    State(state): State<Arc<ReceiverState>>,
    Query(query): Query<ReceiveQuery>,
    headers: HeaderMap,
    body: Body,
) -> impl IntoResponse {
    let file_name = query
        .filename
        .unwrap_or_else(|| "received_file".to_string());

    let content_length = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);

    let safe_file_name = sanitize_filename(&file_name);
    let save_path = state.receive_dir.join(&safe_file_name);

    if !is_safe_path(&state.receive_dir, &save_path) {
        return (StatusCode::BAD_REQUEST, "非法文件名").into_response();
    }

    let _ = state.progress_tx.send(TransferProgressEvent::Started {
        file_name: safe_file_name.clone(),
        file_size: content_length,
        direction: "receive".to_string(),
    });

    let start = std::time::Instant::now();

    match stream_file_to_disk(&save_path, body, &state.progress_tx, &safe_file_name, content_length).await {
        Ok(_) => {
            let duration = start.elapsed().as_millis() as u64;
            let _ = state.progress_tx.send(TransferProgressEvent::Finished {
                file_name: safe_file_name,
                saved_path: save_path.to_string_lossy().to_string(),
                duration_ms: duration,
            });
            (StatusCode::OK, "文件接收成功").into_response()
        }
        Err(e) => {
            let _ = state.progress_tx.send(TransferProgressEvent::Error {
                file_name: safe_file_name,
                message: e.to_string(),
            });
            (StatusCode::INTERNAL_SERVER_ERROR, format!("写入失败: {}", e)).into_response()
        }
    }
}

async fn stream_file_to_disk(
    path: &Path,
    mut body: Body,
    progress_tx: &Sender<TransferProgressEvent>,
    file_name: &str,
    total: u64,
) -> Result<()> {
    let mut file = File::create(path).await?;
    let mut transferred: u64 = 0;
    let start = std::time::Instant::now();
    let mut last_progress = std::time::Instant::now();

    while let Some(chunk_result) = body.next().await {
        let chunk = chunk_result.map_err(|e| anyhow!("读取流失败: {}", e))?;
        file.write_all(&chunk).await?;
        
        transferred += chunk.len() as u64;
        
        let elapsed = start.elapsed().as_secs_f64();
        let speed_mbps = if elapsed > 0.0 {
            (transferred as f64 / (1024.0 * 1024.0)) / elapsed
        } else {
            0.0
        };
        
        if total > 0 && last_progress.elapsed().as_millis() > 100 {
            let percent = (transferred as f64 / total as f64) * 100.0;
            let _ = progress_tx.send(TransferProgressEvent::Progress {
                file_name: file_name.to_string(),
                transferred,
                total,
                percent,
                speed_mbps,
            });
            last_progress = std::time::Instant::now();
        }
    }
    
    file.flush().await?;
    
    let _ = progress_tx.send(TransferProgressEvent::Progress {
        file_name: file_name.to_string(),
        transferred,
        total: if total > 0 { total } else { transferred },
        percent: 100.0,
        speed_mbps: if start.elapsed().as_secs_f64() > 0.0 {
            (transferred as f64 / (1024.0 * 1024.0)) / start.elapsed().as_secs_f64()
        } else {
            0.0
        },
    });
    
    Ok(())
}

fn sanitize_filename(filename: &str) -> String {
    filename
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect()
}

fn is_safe_path(base_dir: &Path, target_path: &Path) -> bool {
    if let Ok(canonical_base) = base_dir.canonicalize() {
        if let Ok(parent) = target_path.parent() {
            if let Ok(canonical_target) = parent.canonicalize() {
                return canonical_target.starts_with(canonical_base);
            }
        }
    }
    target_path.components().all(|c| {
        !matches!(c, std::path::Component::ParentDir | std::path::Component::RootDir)
    })
}
