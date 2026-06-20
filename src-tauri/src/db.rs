use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, TransactionBehavior};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use crate::models::FileIndex;

pub struct Database {
    conn: Mutex<Connection>,
}

impl Database {
    pub fn new<P: AsRef<Path>>(db_path: P) -> Result<Self> {
        let conn = Connection::open(db_path)?;

        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "cache_size", "-20000")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.pragma_update(None, "mmap_size", "30000000000")?;

        let db = Self {
            conn: Mutex::new(conn),
        };
        db.init_tables()?;
        Ok(db)
    }

    fn init_tables(&self) -> Result<()> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;

        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS file_index (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_path TEXT NOT NULL UNIQUE,
                file_name TEXT NOT NULL,
                file_size INTEGER NOT NULL,
                hash_sha256 TEXT NOT NULL,
                mime_type TEXT NOT NULL,
                last_modified TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            "#,
            [],
        )?;

        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS app_config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            "#,
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_name ON file_index(file_name)",
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_hash_sha256 ON file_index(hash_sha256)",
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_path ON file_index(file_path)",
            [],
        )?;

        Ok(())
    }

    pub fn upsert_file(&self, file: &FileIndex) -> Result<i64> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        Self::upsert_file_internal(&conn, file)
    }

    fn upsert_file_internal(conn: &Connection, file: &FileIndex) -> Result<i64> {
        let now = Utc::now().to_rfc3339();

        let existing_id: Option<i64> = conn
            .query_row(
                "SELECT id FROM file_index WHERE file_path = ?1",
                params![file.file_path],
                |row| row.get(0),
            )
            .ok();

        if let Some(id) = existing_id {
            conn.execute(
                r#"
                UPDATE file_index SET
                    file_name = ?2,
                    file_size = ?3,
                    hash_sha256 = ?4,
                    mime_type = ?5,
                    last_modified = ?6,
                    updated_at = ?7
                WHERE id = ?1
                "#,
                params![
                    id,
                    file.file_name,
                    file.file_size,
                    file.hash_sha256,
                    file.mime_type,
                    file.last_modified.to_rfc3339(),
                    now,
                ],
            )?;
            Ok(id)
        } else {
            conn.execute(
                r#"
                INSERT INTO file_index (
                    file_path, file_name, file_size, hash_sha256,
                    mime_type, last_modified, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                "#,
                params![
                    file.file_path,
                    file.file_name,
                    file.file_size,
                    file.hash_sha256,
                    file.mime_type,
                    file.last_modified.to_rfc3339(),
                    now,
                    now,
                ],
            )?;
            Ok(conn.last_insert_rowid())
        }
    }

    pub fn bulk_upsert_files(&self, files: &[FileIndex]) -> Result<(usize, usize)> {
        if files.is_empty() {
            return Ok((0, 0));
        }

        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let tx = conn.unchecked_transaction_with_behavior(TransactionBehavior::Exclusive)?;

        let mut inserted = 0usize;
        let mut updated = 0usize;
        let now = Utc::now().to_rfc3339();

        {
            let mut insert_stmt = tx.prepare(
                r#"
                INSERT OR IGNORE INTO file_index (
                    file_path, file_name, file_size, hash_sha256,
                    mime_type, last_modified, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                "#,
            )?;

            let mut update_stmt = tx.prepare(
                r#"
                UPDATE file_index SET
                    file_name = ?2,
                    file_size = ?3,
                    hash_sha256 = ?4,
                    mime_type = ?5,
                    last_modified = ?6,
                    updated_at = ?7
                WHERE file_path = ?1
                  AND (file_size != ?3 OR last_modified != ?6)
                "#,
            )?;

            for file in files {
                let last_modified_str = file.last_modified.to_rfc3339();

                let rows = insert_stmt.execute(params![
                    file.file_path,
                    file.file_name,
                    file.file_size,
                    file.hash_sha256,
                    file.mime_type,
                    last_modified_str,
                    now,
                    now,
                ])?;

                if rows > 0 {
                    inserted += 1;
                } else {
                    let updated_rows = update_stmt.execute(params![
                        file.file_path,
                        file.file_name,
                        file.file_size,
                        file.hash_sha256,
                        file.mime_type,
                        last_modified_str,
                        now,
                    ])?;
                    if updated_rows > 0 {
                        updated += 1;
                    }
                }
            }
        }

        tx.commit()?;
        Ok((inserted, updated))
    }

    pub fn bulk_delete_paths(&self, paths: &[String]) -> Result<usize> {
        if paths.is_empty() {
            return Ok(0);
        }

        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let tx = conn.unchecked_transaction_with_behavior(TransactionBehavior::Exclusive)?;

        let mut deleted = 0usize;
        {
            let mut stmt = tx.prepare("DELETE FROM file_index WHERE file_path = ?1")?;
            for path in paths {
                deleted += stmt.execute(params![path])?;
            }
        }

        tx.commit()?;
        Ok(deleted)
    }

    pub fn get_path_meta_map(&self) -> Result<HashMap<String, (i64, String)>> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let mut stmt =
            conn.prepare("SELECT file_path, file_size, last_modified FROM file_index")?;

        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                (row.get::<_, i64>(1)?, row.get::<_, String>(2)?),
            ))
        })?;

        let mut map = HashMap::new();
        for row in rows {
            let (k, v) = row?;
            map.insert(k, v);
        }
        Ok(map)
    }

    pub fn delete_by_path(&self, file_path: &str) -> Result<bool> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let affected = conn.execute(
            "DELETE FROM file_index WHERE file_path = ?1",
            params![file_path],
        )?;
        Ok(affected > 0)
    }

    pub fn get_all_paths(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let mut stmt = conn.prepare("SELECT file_path FROM file_index")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut paths = Vec::new();
        for row in rows {
            paths.push(row?);
        }
        Ok(paths)
    }

    pub fn get_by_path(&self, file_path: &str) -> Result<Option<FileIndex>> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let result = conn.query_row(
            "SELECT * FROM file_index WHERE file_path = ?1",
            params![file_path],
            |row| Self::row_to_file_index(row),
        );
        match result {
            Ok(file) => Ok(Some(file)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(anyhow!(e)),
        }
    }

    pub fn get_all_files(&self) -> Result<Vec<FileIndex>> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let mut stmt = conn.prepare("SELECT * FROM file_index ORDER BY file_name ASC")?;
        let rows = stmt.query_map([], |row| Self::row_to_file_index(row))?;
        let mut files = Vec::new();
        for row in rows {
            files.push(row?);
        }
        Ok(files)
    }

    pub fn search_files(&self, query: &str, limit: i64) -> Result<Vec<FileIndex>> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let like_query = format!("%{}%", query);
        let mut stmt = conn.prepare(
            r#"
            SELECT * FROM file_index
            WHERE file_name LIKE ?1 OR hash_sha256 = ?2
            ORDER BY file_name ASC
            LIMIT ?3
            "#,
        )?;
        let rows = stmt.query_map(
            params![like_query, query, limit],
            |row| Self::row_to_file_index(row),
        )?;
        let mut files = Vec::new();
        for row in rows {
            files.push(row?);
        }
        Ok(files)
    }

    pub fn get_file_count(&self) -> Result<i64> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM file_index", [], |row| row.get(0))?;
        Ok(count)
    }

    pub fn clear_all(&self) -> Result<usize> {
        let conn = self.conn.lock().map_err(|e| anyhow!(e.to_string()))?;
        let tx = conn.unchecked_transaction_with_behavior(TransactionBehavior::Exclusive)?;
        let affected = tx.execute("DELETE FROM file_index", [])?;
        tx.execute("VACUUM", [])?;
        tx.commit()?;
        Ok(affected)
    }

    fn row_to_file_index(row: &rusqlite::Row<'_>) -> rusqlite::Result<FileIndex> {
        let last_modified_str: String = row.get(6)?;
        let created_at_str: String = row.get(7)?;
        let updated_at_str: String = row.get(8)?;

        let parse_dt = |s: &str| -> Option<DateTime<Utc>> {
            DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        };

        Ok(FileIndex {
            id: Some(row.get(0)?),
            file_path: row.get(1)?,
            file_name: row.get(2)?,
            file_size: row.get(3)?,
            hash_sha256: row.get(4)?,
            mime_type: row.get(5)?,
            last_modified: parse_dt(&last_modified_str).unwrap_or_else(Utc::now),
            created_at: parse_dt(&created_at_str),
            updated_at: parse_dt(&updated_at_str),
        })
    }
}
