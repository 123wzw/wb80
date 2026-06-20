#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod db;
mod models;
mod receiver;
mod scanner;
mod sender;
mod server;

use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex as TokioMutex;

use crate::commands::{
    check_peer_online, clear_index, get_all_files, get_file_count, get_local_ip_address,
    get_receive_config, get_receive_directory, get_receive_port, get_server_port,
    get_server_status, get_shared_directory, open_in_browser, scan_files, search_files,
    select_directory, select_file, send_file_to_peer, set_receive_directory, set_receive_port,
    set_server_port, set_shared_directory, start_file_server, start_receiver_service,
    stop_file_server, stop_receiver_service, AppState,
};
use crate::db::Database;

fn get_db_path() -> PathBuf {
    if let Ok(app_dir) = std::env::var("APPDATA") {
        let mut path = PathBuf::from(app_dir);
        path.push("LANFileShare");
        std::fs::create_dir_all(&path).ok();
        path.push("files.db");
        path
    } else {
        let mut path = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        path.push("files.db");
        path
    }
}

fn main() {
    let db_path = get_db_path();
    println!("数据库路径: {}", db_path.display());

    let db = Arc::new(Database::new(&db_path).expect("无法初始化数据库"));

    let app_state = AppState {
        db: db.clone(),
        server_handle: TokioMutex::new(None),
        shared_dir: TokioMutex::new(PathBuf::new()),
        server_port: TokioMutex::new(8080),
        server_running: TokioMutex::new(false),
        is_scanning: TokioMutex::new(false),
        receiver_handle: TokioMutex::new(None),
        receive_dir: TokioMutex::new(PathBuf::new()),
        receive_port: TokioMutex::new(8081),
        receiver_running: TokioMutex::new(false),
    };

    tauri::Builder::default()
        .manage(app_state)
        .invoke_handler(tauri::generate_handler![
            select_directory,
            set_shared_directory,
            get_shared_directory,
            set_server_port,
            get_server_port,
            scan_files,
            get_all_files,
            search_files,
            get_file_count,
            clear_index,
            start_file_server,
            stop_file_server,
            get_server_status,
            get_local_ip_address,
            open_in_browser,
            set_receive_directory,
            get_receive_directory,
            set_receive_port,
            get_receive_port,
            get_receive_config,
            start_receiver_service,
            stop_receiver_service,
            send_file_to_peer,
            check_peer_online,
            select_file,
        ])
        .run(tauri::generate_context!())
        .expect("运行 Tauri 应用失败");
}
