use crate::WatcherError;
use notify::{
    Event, EventKind, RecommendedWatcher, RecursiveMode, Result as NotifyResult, Watcher,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// File system events for vault files
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    Created { path: PathBuf, hash: String },
    Modified { path: PathBuf, hash: String },
    Renamed { from: PathBuf, to: PathBuf },
    Deleted { path: PathBuf },
}

/// Statistics for a batch of watch events
#[derive(Debug, Clone)]
pub struct WatchStats {
    pub events_received: usize,
    pub events_processed: usize,
    pub events_skipped: usize,
    pub apply_time_ms: u64,
}

/// File watcher that monitors a vault directory for changes
pub struct FileWatcher {
    _watcher: RecommendedWatcher,
    worker_handle: Option<JoinHandle<()>>,
    shutdown_tx: Sender<()>,
    stats_rx: Receiver<WatchStats>,
}

impl FileWatcher {
    /// Start watching a vault directory
    ///
    /// This spawns a worker thread that debounces and batches events.
    /// Events are processed with a 200ms debounce window.
    pub fn start<P, F>(vault_path: P, mut apply_fn: F) -> Result<Self, WatcherError>
    where
        P: AsRef<Path>,
        F: FnMut(&[WatchEvent]) -> Result<WatchStats, String> + Send + 'static,
    {
        let vault_path = vault_path.as_ref().to_path_buf();

        // Channels
        let (event_tx, event_rx) = channel::<notify::Event>();
        let (shutdown_tx, shutdown_rx) = channel::<()>();
        let (stats_tx, stats_rx) = channel::<WatchStats>();

        // Start notify watcher
        let mut watcher = notify::recommended_watcher(move |res: NotifyResult<Event>| {
            if let Ok(event) = res {
                let _ = event_tx.send(event);
            }
        })
        .map_err(|e| WatcherError::InvalidPath(format!("Failed to create watcher: {}", e)))?;

        watcher
            .watch(&vault_path, RecursiveMode::Recursive)
            .map_err(|e| {
                WatcherError::InvalidPath(format!("Failed to watch path: {}", e))
            })?;

        // Spawn worker thread for debouncing and batching
        let worker_handle = thread::spawn(move || {
            let mut pending_events: HashMap<PathBuf, WatchEvent> = HashMap::new();
            let mut last_batch_time = Instant::now();
            let debounce_duration = Duration::from_millis(200);

            loop {
                // Check for shutdown signal (non-blocking)
                if shutdown_rx.try_recv().is_ok() {
                    // Process any remaining events before shutdown
                    if !pending_events.is_empty() {
                        let events: Vec<_> = pending_events.values().cloned().collect();
                        match apply_fn(&events) {
                            Ok(stats) => {
                                let _ = stats_tx.send(stats);
                            }
                            Err(e) => {
                                eprintln!("[WATCHER] Error applying final batch: {}", e);
                            }
                        }
                    }
                    break;
                }

                // Receive events with timeout to allow periodic batching
                match event_rx.recv_timeout(Duration::from_millis(50)) {
                    Ok(event) => {
                        // Convert notify events to WatchEvents
                        if let Some(watch_event) = convert_event(&event) {
                            // Merge events by path (latest wins)
                            match &watch_event {
                                WatchEvent::Created { path, .. }
                                | WatchEvent::Modified { path, .. }
                                | WatchEvent::Deleted { path } => {
                                    pending_events.insert(path.clone(), watch_event);
                                }
                                WatchEvent::Renamed { from, to } => {
                                    // Remove old path, add new
                                    pending_events.remove(from);
                                    pending_events.insert(to.clone(), watch_event);
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Timeout - check if we should process batch
                    }
                }

                // Process batch if debounce window elapsed and we have events
                if !pending_events.is_empty()
                    && last_batch_time.elapsed() >= debounce_duration
                {
                    let events: Vec<_> = pending_events.values().cloned().collect();
                    pending_events.clear();
                    last_batch_time = Instant::now();

                    // Apply batch
                    match apply_fn(&events) {
                        Ok(stats) => {
                            let _ = stats_tx.send(stats);
                        }
                        Err(e) => {
                            eprintln!("[WATCHER] Error applying batch: {}", e);
                        }
                    }
                }
            }
        });

        Ok(FileWatcher {
            _watcher: watcher,
            worker_handle: Some(worker_handle),
            shutdown_tx,
            stats_rx,
        })
    }

    /// Get receiver for watch statistics (for monitoring/testing)
    pub fn stats_receiver(&self) -> &Receiver<WatchStats> {
        &self.stats_rx
    }

    /// Gracefully shutdown the watcher
    pub fn shutdown(mut self) -> Result<(), WatcherError> {
        // Send shutdown signal
        let _ = self.shutdown_tx.send(());

        // Wait for worker thread
        if let Some(handle) = self.worker_handle.take() {
            handle
                .join()
                .map_err(|_| WatcherError::InvalidPath("Worker thread panicked".to_string()))?;
        }

        Ok(())
    }
}

/// Convert notify::Event to WatchEvent
fn convert_event(event: &notify::Event) -> Option<WatchEvent> {
    // Only process .md files
    let paths: Vec<_> = event
        .paths
        .iter()
        .filter(|p| {
            p.extension()
                .and_then(|ext| ext.to_str())
                .map(|ext| ext == "md")
                .unwrap_or(false)
        })
        .collect();

    if paths.is_empty() {
        return None;
    }

    match &event.kind {
        EventKind::Create(_) => {
            let path = paths[0].clone();
            compute_hash(&path).map(|hash| WatchEvent::Created { path, hash })
        }
        EventKind::Modify(_) => {
            let path = paths[0].clone();
            compute_hash(&path).map(|hash| WatchEvent::Modified { path, hash })
        }
        EventKind::Remove(_) => {
            let path = paths[0].clone();
            Some(WatchEvent::Deleted { path })
        }
        EventKind::Any | EventKind::Access(_) | EventKind::Other => {
            // For renames, notify may send both paths in a single event
            // or separate events - we handle this in the batching logic
            if paths.len() >= 2 {
                Some(WatchEvent::Renamed {
                    from: paths[0].clone(),
                    to: paths[1].clone(),
                })
            } else {
                None
            }
        }
    }
}

/// Compute SHA-256 hash of file content
fn compute_hash(path: &Path) -> Option<String> {
    fs::read(path).ok().map(|content| {
        let hash = Sha256::digest(&content);
        format!("{:x}", hash)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;

    #[test]
    fn test_watcher_detects_create() {
        let temp_dir = TempDir::new().unwrap();
        let vault_path = temp_dir.path();

        let stats_collected = Arc::new(Mutex::new(Vec::new()));
        let stats_clone = stats_collected.clone();

        let watcher = FileWatcher::start(vault_path, move |events| {
            let count = events.len();
            let stats = WatchStats {
                events_received: count,
                events_processed: count,
                events_skipped: 0,
                apply_time_ms: 10,
            };
            stats_clone.lock().unwrap().push(stats.clone());
            Ok(stats)
        })
        .unwrap();

        // Create a file
        let test_file = vault_path.join("test.md");
        fs::write(&test_file, "# Test\n\nContent").unwrap();

        // Wait for event processing
        thread::sleep(Duration::from_millis(500));

        watcher.shutdown().unwrap();

        let collected = stats_collected.lock().unwrap();
        assert!(collected.len() > 0, "Should have received at least one batch");
    }

    #[test]
    fn test_watcher_detects_modify() {
        let temp_dir = TempDir::new().unwrap();
        let vault_path = temp_dir.path();

        // Pre-create file
        let test_file = vault_path.join("test.md");
        fs::write(&test_file, "# Original\n").unwrap();

        let stats_collected = Arc::new(Mutex::new(Vec::new()));
        let stats_clone = stats_collected.clone();

        let watcher = FileWatcher::start(vault_path, move |events| {
            let count = events.len();
            let stats = WatchStats {
                events_received: count,
                events_processed: count,
                events_skipped: 0,
                apply_time_ms: 10,
            };
            stats_clone.lock().unwrap().push(stats.clone());
            Ok(stats)
        })
        .unwrap();

        // Wait for watcher to initialize
        thread::sleep(Duration::from_millis(100));

        // Modify file
        fs::write(&test_file, "# Modified\n\nNew content").unwrap();

        // Wait for event processing
        thread::sleep(Duration::from_millis(500));

        watcher.shutdown().unwrap();

        let collected = stats_collected.lock().unwrap();
        assert!(collected.len() > 0, "Should have received modification event");
    }

    #[test]
    fn test_watcher_detects_delete() {
        let temp_dir = TempDir::new().unwrap();
        let vault_path = temp_dir.path();

        // Pre-create file
        let test_file = vault_path.join("test.md");
        fs::write(&test_file, "# Test\n").unwrap();

        let deleted_detected = Arc::new(Mutex::new(false));
        let deleted_clone = deleted_detected.clone();

        let watcher = FileWatcher::start(vault_path, move |events| {
            for event in events {
                if matches!(event, WatchEvent::Deleted { .. }) {
                    *deleted_clone.lock().unwrap() = true;
                }
            }
            Ok(WatchStats {
                events_received: events.len(),
                events_processed: events.len(),
                events_skipped: 0,
                apply_time_ms: 10,
            })
        })
        .unwrap();

        // Wait for watcher to initialize
        thread::sleep(Duration::from_millis(100));

        // Delete file
        fs::remove_file(&test_file).unwrap();

        // Wait for event processing
        thread::sleep(Duration::from_millis(500));

        watcher.shutdown().unwrap();

        assert!(
            *deleted_detected.lock().unwrap(),
            "Should have detected delete event"
        );
    }
}
