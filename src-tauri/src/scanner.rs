use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use crossbeam_channel::{bounded, Receiver, Sender};
use mime_guess::from_path;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use walkdir::WalkDir;

use crate::db::Database;
use crate::models::{FileIndex, ScanResult};

const BATCH_SIZE: usize = 2000;
const PROGRESS_INTERVAL: usize = 500;

#[derive(Debug, Clone)]
pub enum ScanProgress {
    Discovering {
        found: usize,
    },
    Hashing {
        processed: usize,
        total: usize,
        current_file: String,
    },
    WritingDB {
        written: usize,
        total: usize,
    },
    Finished(ScanResult),
    Error(String),
}

struct FileCandidate {
    path: PathBuf,
    file_name: String,
    file_size: i64,
    last_modified: DateTime<Utc>,
    last_modified_str: String,
    mime_type: String,
}

pub fn compute_sha256<P: AsRef<Path>>(path: P) -> Result<String> {
    let path = path.as_ref();
    let mut file =
        File::open(path).map_err(|e| anyhow!("无法打开文件 {}: {}", path.display(), e))?;

    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 65536];

    loop {
        let bytes_read = file.read(&mut buffer)?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }

    let result = hasher.finalize();
    Ok(format!("{:x}", result))
}

pub fn get_mime_type<P: AsRef<Path>>(path: P) -> String {
    let path = path.as_ref();
    let guess = from_path(path);
    guess.first_or_octet_stream().to_string()
}

fn collect_candidates<P: AsRef<Path>>(
    dir: P,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> Result<Vec<FileCandidate>> {
    let dir = dir.as_ref();
    let mut candidates = Vec::with_capacity(4096);
    let mut count = 0usize;

    let walker = WalkDir::new(dir)
        .follow_links(false)
        .contents_first(false)
        .same_file_system(true);

    for entry in walker.into_iter().filter_map(|e| e.ok()) {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }

        let (size, modified, modified_str) = match get_file_meta_fast(path) {
            Ok(v) => v,
            Err(_) => continue,
        };

        let file_name = match path.file_name() {
            Some(n) => n.to_string_lossy().to_string(),
            None => continue,
        };

        let mime = get_mime_type(path);

        candidates.push(FileCandidate {
            path: path.to_path_buf(),
            file_name,
            file_size: size,
            last_modified: modified,
            last_modified_str: modified_str,
            mime_type: mime,
        });

        count += 1;
        if count % PROGRESS_INTERVAL == 0 {
            if let Some(tx) = progress_tx {
                let _ = tx.try_send(ScanProgress::Discovering { found: count });
            }
        }
    }

    if let Some(tx) = progress_tx {
        let _ = tx.try_send(ScanProgress::Discovering { found: count });
    }

    Ok(candidates)
}

fn get_file_meta_fast(path: &Path) -> Result<(i64, DateTime<Utc>, String)> {
    let metadata = fs::metadata(path)
        .map_err(|e| anyhow!("无法读取文件元数据 {}: {}", path.display(), e))?;

    let size = metadata.len() as i64;
    let modified: DateTime<Utc> = metadata.modified()?.into();
    let modified_str = modified.to_rfc3339();

    Ok((size, modified, modified_str))
}

fn filter_needs_hashing(
    candidates: Vec<FileCandidate>,
    db: &Arc<Database>,
) -> (Vec<FileCandidate>, HashSet<String>) {
    let existing_meta = match db.get_path_meta_map() {
        Ok(m) => m,
        Err(_) => return (candidates, HashSet::new()),
    };

    let existing_paths: HashSet<String> = existing_meta.keys().cloned().collect();

    let needs_hashing: Vec<FileCandidate> = candidates
        .into_iter()
        .filter(|c| {
            let path_str = c.path.to_string_lossy().to_string();
            match existing_meta.get(&path_str) {
                Some((stored_size, stored_modified)) => {
                    stored_size != &c.file_size || stored_modified != &c.last_modified_str
                }
                None => true,
            }
        })
        .collect();

    (needs_hashing, existing_paths)
}

fn hash_candidates_parallel(
    candidates: Vec<FileCandidate>,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> (Vec<FileIndex>, Vec<String>) {
    let total = candidates.len();
    let processed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let errors = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    let results: Vec<FileIndex> = candidates
        .into_par_iter()
        .filter_map(|c| {
            let hash = match compute_sha256(&c.path) {
                Ok(h) => h,
                Err(e) => {
                    if let Ok(mut err) = errors.lock() {
                        err.push(format!("{}: {}", c.path.display(), e));
                    }
                    return None;
                }
            };

            let current = processed.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;

            if current % PROGRESS_INTERVAL == 0 || current == total {
                if let Some(tx) = progress_tx {
                    let _ = tx.try_send(ScanProgress::Hashing {
                        processed: current,
                        total,
                        current_file: c.file_name.clone(),
                    });
                }
            }

            Some(FileIndex {
                id: None,
                file_path: c.path.to_string_lossy().to_string(),
                file_name: c.file_name,
                file_size: c.file_size,
                hash_sha256: hash,
                mime_type: c.mime_type,
                last_modified: c.last_modified,
                created_at: None,
                updated_at: None,
            })
        })
        .collect();

    let errors = Arc::try_unwrap(errors)
        .ok()
        .and_then(|m| m.into_inner().ok())
        .unwrap_or_default();

    (results, errors)
}

fn bulk_write_to_db(
    file_indices: &[FileIndex],
    db: &Arc<Database>,
    progress_tx: Option<&Sender<ScanProgress>>,
) -> Result<(usize, usize)> {
    let total = file_indices.len();
    let mut total_inserted = 0usize;
    let mut total_updated = 0usize;

    if total == 0 {
        if let Some(tx) = progress_tx {
            let _ = tx.try_send(ScanProgress::WritingDB {
                written: 0,
                total: 0,
            });
        }
        return Ok((0, 0));
    }

    for (i, chunk) in file_indices.chunks(BATCH_SIZE).enumerate() {
        let (inserted, updated) = db.bulk_upsert_files(chunk)?;
        total_inserted += inserted;
        total_updated += updated;

        let written = std::cmp::min((i + 1) * BATCH_SIZE, total);
        if let Some(tx) = progress_tx {
            let _ = tx.try_send(ScanProgress::WritingDB { written, total });
        }
    }

    Ok((total_inserted, total_updated))
}

fn find_deleted_files(
    current_files: &[FileCandidate],
    existing_paths: &HashSet<String>,
    db: &Arc<Database>,
) -> Result<usize> {
    let current_set: HashSet<String> = current_files
        .iter()
        .map(|c| c.path.to_string_lossy().to_string())
        .collect();

    let to_delete: Vec<String> = existing_paths
        .iter()
        .filter(|p| !current_set.contains(*p))
        .cloned()
        .collect();

    if to_delete.is_empty() {
        return Ok(0);
    }

    let mut total_deleted = 0usize;
    for chunk in to_delete.chunks(BATCH_SIZE) {
        total_deleted += db.bulk_delete_paths(chunk)?;
    }

    Ok(total_deleted)
}

pub fn scan_directory<P: AsRef<Path>>(dir: P, db: &Arc<Database>) -> Result<ScanResult> {
    scan_directory_with_progress(dir, db, None)
}

pub fn scan_directory_with_progress<P: AsRef<Path>>(
    dir: P,
    db: &Arc<Database>,
    progress_tx: Option<Sender<ScanProgress>>,
) -> Result<ScanResult> {
    let dir = dir.as_ref();
    if !dir.exists() {
        return Err(anyhow!("目录不存在: {}", dir.display()));
    }
    if !dir.is_dir() {
        return Err(anyhow!("路径不是目录: {}", dir.display()));
    }

    let start_time = Instant::now();
    let mut all_errors: Vec<String> = Vec::new();

    let candidates = collect_candidates(dir, progress_tx.as_ref())?;
    let total_files = candidates.len();

    let (needs_hashing, existing_paths) = filter_needs_hashing(candidates.clone(), db);

    let to_hash_count = needs_hashing.len();

    let (hashed_indices, hash_errors) =
        hash_candidates_parallel(needs_hashing, progress_tx.as_ref());
    all_errors.extend(hash_errors);

    let (new_files, updated_files) =
        bulk_write_to_db(&hashed_indices, db, progress_tx.as_ref()).unwrap_or((0, 0));

    let deleted_files = find_deleted_files(&candidates, &existing_paths, db).unwrap_or(0);

    let duration_ms = start_time.elapsed().as_millis() as u64;

    let result = ScanResult {
        total_files,
        new_files,
        updated_files,
        deleted_files,
        errors: all_errors,
        duration_ms,
    };

    if let Some(tx) = progress_tx {
        let _ = tx.try_send(ScanProgress::Finished(result.clone()));
    }

    Ok(result)
}

pub fn create_scan_channel() -> (Sender<ScanProgress>, Receiver<ScanProgress>) {
    bounded(128)
}

pub fn create_file_index<P: AsRef<Path>>(path: P) -> Result<FileIndex> {
    let path = path.as_ref();
    let file_path = path.to_string_lossy().to_string();
    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow!("无法获取文件名: {}", path.display()))?
        .to_string_lossy()
        .to_string();

    let metadata = fs::metadata(path)?;
    let file_size = metadata.len() as i64;
    let last_modified: DateTime<Utc> = metadata.modified()?.into();

    let hash_sha256 = compute_sha256(path)?;
    let mime_type = get_mime_type(path);

    Ok(FileIndex {
        id: None,
        file_path,
        file_name,
        file_size,
        hash_sha256,
        mime_type,
        last_modified,
        created_at: None,
        updated_at: None,
    })
}
