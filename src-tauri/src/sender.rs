use anyhow::{anyhow, Result};
use crossbeam_channel::Sender;
use futures::Stream;
use percent_encoding::{percent_encode, NON_ALPHANUMERIC};
use reqwest::Client;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio_util::io::ReaderStream;

use crate::models::TransferProgressEvent;

const CHUNK_SIZE: usize = 64 * 1024;

pub async fn send_file(
    target_host: &str,
    target_port: u16,
    file_path: &Path,
    progress_tx: Sender<TransferProgressEvent>,
) -> Result<()> {
    if !file_path.exists() {
        return Err(anyhow!("文件不存在: {}", file_path.display()));
    }

    let file_name = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown_file")
        .to_string();

    let metadata = std::fs::metadata(file_path)?;
    let file_size = metadata.len();

    let _ = progress_tx.send(TransferProgressEvent::Started {
        file_name: file_name.clone(),
        file_size,
        direction: "send".to_string(),
    });

    let start = std::time::Instant::now();

    let url = format!(
        "http://{}:{}/api/receive?filename={}",
        target_host,
        target_port,
        percent_encode(file_name.as_bytes(), NON_ALPHANUMERIC)
    );

    let file = File::open(file_path).await?;
    let reader_stream = ReaderStream::with_capacity(file, CHUNK_SIZE);

    let progress_stream = ProgressStream::new(
        reader_stream,
        file_size,
        file_name.clone(),
        progress_tx.clone(),
    );

    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(3600))
        .build()?;

    let body = reqwest::Body::wrap_stream(progress_stream);

    let response = client
        .post(&url)
        .header("Content-Length", file_size)
        .body(body)
        .send()
        .await?;

    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        let _ = progress_tx.send(TransferProgressEvent::Error {
            file_name: file_name.clone(),
            message: format!("HTTP {}: {}", status, text),
        });
        return Err(anyhow!("发送失败: HTTP {} {}", status, text));
    }

    let duration = start.elapsed().as_millis() as u64;

    let _ = progress_tx.send(TransferProgressEvent::Finished {
        file_name,
        saved_path: file_path.to_string_lossy().to_string(),
        duration_ms: duration,
    });

    Ok(())
}

struct ProgressStream<S> {
    inner: S,
    total: u64,
    transferred: u64,
    file_name: String,
    progress_tx: Sender<TransferProgressEvent>,
    start_time: std::time::Instant,
    last_progress: std::time::Instant,
}

impl<S> ProgressStream<S> {
    fn new(inner: S, total: u64, file_name: String, progress_tx: Sender<TransferProgressEvent>) -> Self {
        Self {
            inner,
            total,
            transferred: 0,
            file_name,
            progress_tx,
            start_time: std::time::Instant::now(),
            last_progress: std::time::Instant::now(),
        }
    }
}

impl<S, E> Stream for ProgressStream<S>
where
    S: Stream<Item = Result<bytes::Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    type Item = Result<bytes::Bytes, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = Pin::new(&mut self.inner).poll_next(cx);
        
        match poll {
            Poll::Ready(Some(Ok(bytes))) => {
                self.transferred += bytes.len() as u64;
                
                let elapsed = self.start_time.elapsed().as_secs_f64();
                let speed_mbps = if elapsed > 0.0 {
                    (self.transferred as f64 / (1024.0 * 1024.0)) / elapsed
                } else {
                    0.0
                };
                
                if self.last_progress.elapsed().as_millis() > 100 && self.total > 0 {
                    let percent = (self.transferred as f64 / self.total as f64) * 100.0;
                    let _ = self.progress_tx.send(TransferProgressEvent::Progress {
                        file_name: self.file_name.clone(),
                        transferred: self.transferred,
                        total: self.total,
                        percent,
                        speed_mbps,
                    });
                    self.last_progress = std::time::Instant::now();
                }
                
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                let _ = self.progress_tx.send(TransferProgressEvent::Progress {
                    file_name: self.file_name.clone(),
                    transferred: self.transferred,
                    total: self.total,
                    percent: 100.0,
                    speed_mbps: if self.start_time.elapsed().as_secs_f64() > 0.0 {
                        (self.transferred as f64 / (1024.0 * 1024.0)) / self.start_time.elapsed().as_secs_f64()
                    } else {
                        0.0
                    },
                });
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

pub async fn check_receiver_online(host: &str, port: u16) -> bool {
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build();
    
    let client = match client {
        Ok(c) => c,
        Err(_) => return false,
    };
    
    let url = format!("http://{}:{}/api/receive/health", host, port);
    
    match client.get(&url).send().await {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}
