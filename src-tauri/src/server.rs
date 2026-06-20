use anyhow::{anyhow, Result};
use axum::{
    body::StreamBody,
    extract::{Path, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Html, Json},
    routing::get,
    Router,
};
use chrono::{DateTime, Utc};
use percent_encoding::{percent_decode_str, percent_encode, NON_ALPHANUMERIC};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Path as StdPath, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio_util::io::ReaderStream;
use tower_http::cors::{Any, CorsLayer};

use crate::db::Database;
use crate::models::FileIndex;

#[derive(Clone)]
pub struct ServerState {
    pub shared_dir: PathBuf,
    pub db: Arc<Database>,
    pub start_time: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct SearchQuery {
    q: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct ApiResponse<T> {
    success: bool,
    data: Option<T>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
struct FileItem {
    id: Option<i64>,
    name: String,
    path: String,
    size: i64,
    size_formatted: String,
    hash: String,
    mime: String,
    modified: String,
    download_url: String,
}

fn format_size(bytes: i64) -> String {
    const KB: i64 = 1024;
    const MB: i64 = KB * 1024;
    const GB: i64 = MB * 1024;
    const TB: i64 = GB * 1024;

    if bytes >= TB {
        format!("{:.2} TB", bytes as f64 / TB as f64)
    } else if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

fn to_file_item(file: &FileIndex, base_url: &str) -> FileItem {
    let encoded_path = percent_encode(file.file_path.as_bytes(), NON_ALPHANUMERIC).to_string();
    FileItem {
        id: file.id,
        name: file.file_name.clone(),
        path: file.file_path.clone(),
        size: file.file_size,
        size_formatted: format_size(file.file_size),
        hash: file.hash_sha256.clone(),
        mime: file.mime_type.clone(),
        modified: file.last_modified.format("%Y-%m-%d %H:%M:%S").to_string(),
        download_url: format!("{}/download/{}", base_url, encoded_path),
    }
}

async fn index_handler(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    let base_url = "".to_string();
    let files = match state.db.get_all_files() {
        Ok(f) => f,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::<Vec<FileItem>> {
            success: false,
            data: None,
            error: Some(e.to_string()),
        })).into_response(),
    };

    let file_items: Vec<FileItem> = files.iter().map(|f| to_file_item(f, &base_url)).collect();

    Html(render_html_page(&file_items, "", "")).into_response()
}

async fn api_list_handler(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    match state.db.get_all_files() {
        Ok(files) => {
            let base_url = "".to_string();
            let file_items: Vec<FileItem> = files.iter().map(|f| to_file_item(f, &base_url)).collect();
            Json(ApiResponse {
                success: true,
                data: Some(file_items),
                error: None,
            }).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::<Vec<FileItem>> {
            success: false,
            data: None,
            error: Some(e.to_string()),
        })).into_response(),
    }
}

async fn api_search_handler(
    State(state): State<Arc<ServerState>>,
    Query(query): Query<SearchQuery>,
) -> impl IntoResponse {
    let q = query.q.unwrap_or_default();
    let limit = query.limit.unwrap_or(100);

    if q.is_empty() {
        return Json(ApiResponse {
            success: true,
            data: Some(Vec::<FileItem>::new()),
            error: None,
        }).into_response();
    }

    match state.db.search_files(&q, limit) {
        Ok(files) => {
            let base_url = "".to_string();
            let file_items: Vec<FileItem> = files.iter().map(|f| to_file_item(f, &base_url)).collect();
            Json(ApiResponse {
                success: true,
                data: Some(file_items),
                error: None,
            }).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::<Vec<FileItem>> {
            success: false,
            data: None,
            error: Some(e.to_string()),
        })).into_response(),
    }
}

async fn download_handler(
    State(state): State<Arc<ServerState>>,
    Path(encoded_path): Path<String>,
) -> impl IntoResponse {
    let decoded_path = match percent_decode_str(&encoded_path).decode_utf8() {
        Ok(p) => p.to_string(),
        Err(e) => return (StatusCode::BAD_REQUEST, format!("路径解码失败: {}", e)).into_response(),
    };

    let file_path = StdPath::new(&decoded_path);

    if !file_path.exists() {
        return (StatusCode::NOT_FOUND, "文件不存在").into_response();
    }

    if !file_path.is_file() {
        return (StatusCode::BAD_REQUEST, "不是文件").into_response();
    }

    if !file_path.starts_with(&state.shared_dir) {
        return (StatusCode::FORBIDDEN, "禁止访问").into_response();
    }

    let file = match File::open(file_path).await {
        Ok(f) => f,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("无法打开文件: {}", e)).into_response(),
    };

    let metadata = match file.metadata().await {
        Ok(m) => m,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("无法读取文件元数据: {}", e)).into_response(),
    };

    let file_name = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("download");

    let content_disposition = format!(
        "attachment; filename*=UTF-8''{}",
        percent_encode(file_name.as_bytes(), NON_ALPHANUMERIC)
    );

    let mime = mime_guess::from_path(file_path)
        .first_or_octet_stream()
        .to_string();

    let stream = ReaderStream::new(file);
    let body = StreamBody::new(stream);

    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&content_disposition).unwrap(),
    );
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from(metadata.len()),
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&mime).unwrap(),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000"),
    );

    (headers, body).into_response()
}

async fn api_stats_handler(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    #[derive(Serialize)]
    struct Stats {
        total_files: i64,
        shared_dir: String,
        start_time: String,
        uptime_seconds: i64,
    }

    let total_files = state.db.get_file_count().unwrap_or(0);
    let now = Utc::now();
    let uptime = (now - state.start_time).num_seconds();

    Json(ApiResponse {
        success: true,
        data: Some(Stats {
            total_files,
            shared_dir: state.shared_dir.to_string_lossy().to_string(),
            start_time: state.start_time.format("%Y-%m-%d %H:%M:%S").to_string(),
            uptime_seconds: uptime,
        }),
        error: None,
    })
}

fn render_html_page(files: &[FileItem], search_query: &str, _search_results: &str) -> String {
    let file_rows: String = files
        .iter()
        .map(|f| {
            format!(
                r#"
                <tr class="hover:bg-gray-50">
                    <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-900">
                        <a href="{}" class="text-blue-600 hover:text-blue-800 underline" download>{}</a>
                    </td>
                    <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">{}</td>
                    <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">{}</td>
                    <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500 font-mono text-xs">{}</td>
                    <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">{}</td>
                </tr>
                "#,
                f.download_url,
                html_escape(&f.name),
                f.size_formatted,
                f.mime,
                &f.hash[..16],
                f.modified,
            )
        })
        .collect();

    let file_count = files.len();

    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>局域网文件共享</title>
    <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-gray-100 min-h-screen">
    <div class="max-w-7xl mx-auto px-4 py-8">
        <div class="bg-white rounded-lg shadow-lg p-6 mb-6">
            <h1 class="text-3xl font-bold text-gray-800 mb-2">📁 局域网文件共享</h1>
            <p class="text-gray-600 mb-6">共 <span class="font-semibold text-blue-600">{}</span> 个文件</p>
            
            <form class="mb-6" onsubmit="event.preventDefault(); performSearch();">
                <div class="flex gap-2">
                    <input 
                        type="text" 
                        id="searchInput" 
                        placeholder="搜索文件名或 SHA-256 哈希值..." 
                        value="{}"
                        class="flex-1 px-4 py-2 border border-gray-300 rounded-lg focus:outline-none focus:ring-2 focus:ring-blue-500 focus:border-transparent"
                    >
                    <button 
                        type="submit" 
                        class="px-6 py-2 bg-blue-600 text-white rounded-lg hover:bg-blue-700 transition-colors font-medium"
                    >
                        🔍 搜索
                    </button>
                    <button 
                        type="button" 
                        onclick="document.getElementById('searchInput').value=''; performSearch();" 
                        class="px-4 py-2 bg-gray-200 text-gray-700 rounded-lg hover:bg-gray-300 transition-colors"
                    >
                        重置
                    </button>
                </div>
            </form>

            <div id="searchResults" class="mb-4 hidden">
                <span class="text-sm text-gray-600">搜索结果：<span id="resultCount" class="font-semibold">0</span> 个文件</span>
            </div>
        </div>

        <div class="bg-white rounded-lg shadow-lg overflow-hidden">
            <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-gray-200">
                    <thead class="bg-gray-50">
                        <tr>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">文件名</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">大小</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">类型</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">SHA-256</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">修改时间</th>
                        </tr>
                    </thead>
                    <tbody id="fileTableBody" class="bg-white divide-y divide-gray-200">
                        {}
                    </tbody>
                </table>
            </div>
            
            <div id="emptyState" class="{} py-12 text-center text-gray-500">
                <svg class="mx-auto h-12 w-12 text-gray-400 mb-4" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                    <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M3 7v10a2 2 0 002 2h14a2 2 0 002-2V9a2 2 0 00-2-2h-6l-2-2H5a2 2 0 00-2 2z" />
                </svg>
                <p>暂无文件</p>
            </div>
        </div>

        <div class="mt-6 text-center text-sm text-gray-500">
            <p>局域网文件共享服务 | 点击文件名即可下载</p>
        </div>
    </div>

    <script>
    async function performSearch() {{
        const query = document.getElementById('searchInput').value;
        const tbody = document.getElementById('fileTableBody');
        const emptyState = document.getElementById('emptyState');
        const searchResults = document.getElementById('searchResults');
        const resultCount = document.getElementById('resultCount');

        if (!query.trim()) {{
            location.reload();
            return;
        }}

        try {{
            const response = await fetch('/api/search?q=' + encodeURIComponent(query));
            const data = await response.json();
            
            if (data.success && data.data) {{
                searchResults.classList.remove('hidden');
                resultCount.textContent = data.data.length;
                
                if (data.data.length === 0) {{
                    tbody.innerHTML = '';
                    emptyState.classList.remove('hidden');
                    emptyState.querySelector('p').textContent = '没有找到匹配的文件';
                }} else {{
                    emptyState.classList.add('hidden');
                    tbody.innerHTML = data.data.map(f => `
                        <tr class="hover:bg-gray-50">
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-900">
                                <a href="${{f.download_url}}" class="text-blue-600 hover:text-blue-800 underline" download>${{escapeHtml(f.name)}}</a>
                            </td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">${{f.size_formatted}}</td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">${{f.mime}}</td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500 font-mono text-xs">${{f.hash.substring(0, 16)}}</td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">${{f.modified}}</td>
                        </tr>
                    `).join('');
                }}
            }}
        }} catch (e) {{
            console.error('搜索失败:', e);
        }}
    }}

    function escapeHtml(text) {{
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }}
    </script>
</body>
</html>
"#,
        file_count,
        search_query,
        file_rows,
        if file_count > 0 { "hidden" } else { "" }
    )
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

pub async fn start_server(
    shared_dir: PathBuf,
    db: Arc<Database>,
    port: u16,
) -> Result<()> {
    if !shared_dir.exists() {
        return Err(anyhow!("共享目录不存在: {}", shared_dir.display()));
    }

    let state = Arc::new(ServerState {
        shared_dir: shared_dir.clone(),
        db,
        start_time: Utc::now(),
    });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/api/files", get(api_list_handler))
        .route("/api/search", get(api_search_handler))
        .route("/api/stats", get(api_stats_handler))
        .route("/download/:path", get(download_handler))
        .with_state(state)
        .layer(cors);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("文件服务器启动于 http://0.0.0.0:{}", port);
    println!("共享目录: {}", shared_dir.display());

    axum::Server::bind(&addr)
        .serve(app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .map_err(|e| anyhow!("服务器错误: {}", e))?;

    Ok(())
}

pub fn get_local_ip() -> Result<String> {
    use std::net::UdpSocket;
    
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.connect("8.8.8.8:80")?;
    let addr = socket.local_addr()?;
    
    Ok(addr.ip().to_string())
}
