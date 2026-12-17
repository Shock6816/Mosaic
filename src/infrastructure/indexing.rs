//! The background indexing lifecycle, independent of any UI. Owns the shared
//! [`Catalog`], scans/loads each fixed NTFS volume, keeps it live via USN
//! watchers, and persists the on-disk cache. Used both by the in-process GUI
//! ([`crate::presentation::state::AppState`]) and the background service, so it
//! lives in `infrastructure` with no presentation dependency.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};

use super::scan_plan::{self, InProgress};
use crate::application::{Catalog, IndexStatus, SearchIndex};
use crate::infrastructure::cache;
use crate::infrastructure::ntfs::{
    catch_up, journal_state, ntfs_fixed_drives, volume_serial, CatchUp, MftReader, UsnWatcher,
};

/// How often the cache saver appends what changed to the cache's log (KBs: see `cache`). Keeps the saved journal
/// position minutes old, so a crash costs a short replay, never the rescan a wrapped journal (~8 h of a busy
/// disk) forces.
const CACHE_SAVE_INTERVAL: Duration = Duration::from_secs(300);

#[cfg(test)]
mod scan_bench {
    /// How long a full scan of every drive takes, nothing saved. From an administrator's terminal:
    /// `$env:MOSAIC_SCAN='serial'` (or `'parallel'`), then
    /// `cargo test --release --bin mosaic-wrapper bench_full_scan -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_full_scan() {
        use super::*;
        let parallel = std::env::var("MOSAIC_SCAN").as_deref() != Ok("serial");
        let volumes: Vec<_> = ntfs_fixed_drives().into_iter().map(|drive| scan_plan::Volume { drive, disks: scan_plan::disks_of(drive), used: scan_plan::used_on(drive) }).collect();
        for v in &volumes {
            println!("BENCH {}: on disks {:?}, {} GB used", v.drive, v.disks, v.used >> 30);
        }
        let stages = scan_plan::plan(&volumes, parallel);
        println!("BENCH {} {stages:?}", if parallel { "parallel" } else { "serial" });
        let began = std::time::Instant::now();
        scan_plan::run(
            stages,
            SCANS_AT_ONCE,
            |drive| {
                let t = std::time::Instant::now();
                let r = scan_volume(drive, &AtomicUsize::new(0)).map(|v| v.index.len());
                (r, t.elapsed())
            },
            |drive, (r, took)| match r {
                Ok(n) => println!("BENCH {drive}: {n} entries in {:.1} s", took.as_secs_f64()),
                Err(e) => println!("BENCH {drive}: failed ({e})"),
            },
        );
        println!("BENCH total {:.1} s", began.elapsed().as_secs_f64());
    }
}

/// What [`save_caches`] saves, set once the volumes are online.
static SAVER: OnceLock<(Arc<RwLock<Catalog>>, Vec<IndexedVolume>)> = OnceLock::new();
/// `CHANGES` as of the last save; the lock also keeps the saver and a stop from writing the same file at once.
static SAVED_AT: Mutex<u64> = Mutex::new(0);

/// Where indexing is in its lifecycle.
enum Phase {
    Indexing,
    Ready,
    Error(String),
}

/// A volume that finished indexing, plus what the cache saver needs.
struct IndexedVolume {
    drive: char,
    serial: u32,
}

/// Drives the index: builds it, keeps it live, and exposes it + a status
/// snapshot. Cheap to clone the shared [`Catalog`] handle out for searching.
pub struct Indexer {
    catalog: Arc<RwLock<Catalog>>,
    phase: Arc<RwLock<Phase>>,
    /// Entries committed from volumes already finished.
    committed: Arc<AtomicUsize>,
    /// The volumes being read right now (several, when they are on different disks), with their entry counts so far.
    reading: Arc<InProgress>,
    drives: Arc<RwLock<Vec<char>>>,
    watchers: Arc<Mutex<Vec<UsnWatcher>>>,
}

impl Default for Indexer {
    fn default() -> Self {
        Self::new()
    }
}

impl Indexer {
    pub fn new() -> Self {
        Self {
            catalog: Arc::new(RwLock::new(Catalog::default())),
            phase: Arc::new(RwLock::new(Phase::Indexing)),
            committed: Arc::new(AtomicUsize::new(0)),
            reading: Arc::default(),
            drives: Arc::new(RwLock::new(Vec::new())),
            watchers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The shared catalog handle, for running searches.
    pub fn catalog(&self) -> Arc<RwLock<Catalog>> {
        self.catalog.clone()
    }

    /// Bring every fixed NTFS volume online on a background thread: load its
    /// cached index and replay journal changes where possible, otherwise scan
    /// the MFT. Each volume starts its USN watcher as it completes.
    pub fn start(&self) {
        let catalog = self.catalog.clone();
        let phase = self.phase.clone();
        let committed = self.committed.clone();
        let reading = self.reading.clone();
        let drives_slot = self.drives.clone();
        let watchers = self.watchers.clone();

        let (content_tx, content_rx) = std::sync::mpsc::channel();
        crate::contentindex::spawn_consumer(content_rx);

        thread::spawn(move || {
            let drives = ntfs_fixed_drives();
            *drives_slot.write() = drives.clone();

            if drives.is_empty() {
                *phase.write() = Phase::Error("no fixed NTFS volumes found".into());
                return;
            }

            let mut indexed: Vec<IndexedVolume> = Vec::new();
            let mut content_current = crate::contentindex::take_done();
            let mut last_error = String::new();

            // What a finished volume goes through, on this thread one at a time, whichever order they finish in.
            let mut finished = |drive: char, outcome: Result<OnlineVolume, String>| {
                match outcome {
                    Ok(volume) => {
                        let serial = volume.serial;
                        content_current &= volume.replayed;
                        let count = volume.index.len();
                        // A fresh scan is saved before publishing so a cache exists immediately. A loaded one isn't
                        // rewritten: it plus the journal still gets the next start here.
                        // whatever changed on it while it wasn't indexed is for a full content pass to find
                        let may_save = volume.replayed || crate::contentindex::invalidate();
                        if let (false, true, Some(next_usn)) = (volume.replayed, may_save, volume.resume_usn) {
                            let _ = cache::save(
                                drive,
                                serial,
                                volume.journal_id,
                                next_usn,
                                volume.index.parts(),
                            );
                            let _ = crate::datestore::save();
                        }
                        catalog.write().upsert_volume(volume.index);
                        watchers.lock().push(UsnWatcher::spawn(
                            drive,
                            catalog.clone(),
                            volume.resume_usn,
                            Some(content_tx.clone()),
                        ));
                        // no longer "being read" before it counts as committed, so a concurrent status()
                        // (committed + reading) can't count this volume twice
                        reading.end(drive);
                        committed.fetch_add(count, Ordering::Relaxed);
                        indexed.push(IndexedVolume { drive, serial });
                    }
                    Err(e) => {
                        reading.end(drive);
                        last_error = e;
                    }
                }
            };

            // Cached volumes first, one after another: they take seconds. What has no usable cache is scanned.
            let mut to_scan = Vec::new();
            for drive in drives {
                let progress = reading.begin(drive);
                match load_cached(drive, &progress, &content_tx) {
                    Some(volume) => finished(drive, Ok(volume)),
                    None => {
                        reading.end(drive);
                        to_scan.push(scan_plan::Volume { drive, disks: scan_plan::disks_of(drive), used: scan_plan::used_on(drive) });
                    }
                }
            }
            let stages = scan_plan::plan(&to_scan, scan_plan::parallel());
            scan_plan::run(stages, SCANS_AT_ONCE, |drive| scan_volume(drive, &reading.begin(drive)), &mut finished);

            *phase.write() = if indexed.is_empty() {
                // The usual cause now is an unelevated GUI with no service to
                // read the volumes for it — point at both ways out.
                Phase::Error(format!(
                    "couldn't read the NTFS volumes ({last_error}) — install the background \
                     service in Settings, or launch Mosaic as administrator"
                ))
            } else {
                Phase::Ready
            };

            if !indexed.is_empty() {
                // the full content scan only when something may have been missed: a volume scanned from scratch (its
                // changes while we were off are unknown) or an earlier scan that never finished. Otherwise the
                // journal replay above already sent every change since the last run to the content index.
                if content_current {
                    crate::contentindex::mark_complete();
                } else {
                    let scan_catalog = catalog.clone();
                    thread::spawn(move || {
                        // before the file list: it takes a while, and the list goes stale if the index re-sorts meanwhile
                        crate::contentindex::trim();
                        let refs = scan_catalog.read().file_records();
                        crate::contentindex::bulk_index(refs.len(), |from, n| scan_catalog.read().files_at(&refs[from..(from + n).min(refs.len())]));
                    });
                }
                spawn_cache_saver(catalog, indexed);
            }
        });
    }

    /// Current status snapshot for the UI / IPC.
    pub fn status(&self) -> IndexStatus {
        let count = self.committed.load(Ordering::Relaxed) + self.reading.entries();
        let mut s = match &*self.phase.read() {
            Phase::Indexing => {
                let reading = self.reading.label();
                let volume = if reading.is_empty() { "volumes".to_string() } else { reading };
                IndexStatus::indexing(volume, count)
            }
            Phase::Ready => IndexStatus::ready(self.volume_label(), count),
            Phase::Error(message) => IndexStatus::error(self.volume_label(), message.clone()),
        };
        s.changes = super::ntfs::CHANGES.load(Ordering::Relaxed);
        if let Some((done, total)) = crate::contentindex::progress() {
            (s.content_done, s.content_total) = (done, total);
        }
        s
    }

    fn volume_label(&self) -> String {
        let drives = self.drives.read();
        if drives.is_empty() {
            return "-".into();
        }
        drives
            .iter()
            .map(|d| format!("{d}:"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Full scans running at the same time, at most: each holds its index in memory while it is built.
const SCANS_AT_ONCE: usize = 4;

/// A volume brought online, with the journal position to resume the watcher.
struct OnlineVolume {
    /// Loaded from the cache and caught up from the journal (every change since reported to the content index),
    /// rather than scanned from scratch.
    replayed: bool,
    serial: u32,
    index: SearchIndex,
    journal_id: u64,
    resume_usn: Option<i64>,
}

/// A volume from its cached index, caught up from the journal; `None` when it has to be scanned.
fn load_cached(
    drive: char,
    progress: &AtomicUsize,
    sink: &std::sync::mpsc::Sender<super::ntfs::ChangeEvent>,
) -> Option<OnlineVolume> {
    let serial = volume_serial(drive);
    let snapshot = cache::load(drive)?;
    if snapshot.volume_serial != serial {
        return None;
    }
    let journal_id = snapshot.journal_id;
    let mut recs = snapshot.recs;
    crate::application::index::drop_orphans(&mut recs);
    let mut index = SearchIndex::from_parts(drive, recs, snapshot.names);
    for frame in &snapshot.log {
        index.replay(cache::changes(frame)); // a frame at a time: the whole log decoded is 100+ MB
    }
    progress.store(index.len(), Ordering::Relaxed);
    match catch_up(drive, journal_id, snapshot.next_usn, &mut index, Some(sink)) {
        CatchUp::Caught { next_usn } => Some(OnlineVolume { replayed: true, serial, index, journal_id, resume_usn: Some(next_usn) }),
        _ => None,
    }
}

/// A volume from a scan of its MFT.
fn scan_volume(drive: char, progress: &AtomicUsize) -> Result<OnlineVolume, String> {
    // Capture the journal position first so any change during the scan is replayed (idempotently) on the next load
    // rather than lost.
    let serial = volume_serial(drive);
    let journal = journal_state(drive);
    let mut reader = MftReader::open(drive).map_err(|e| e.to_string())?;
    let index = SearchIndex::build_from(&mut reader, progress).map_err(|e| e.to_string())?;

    Ok(OnlineVolume {
        replayed: false,
        serial,
        index,
        journal_id: journal.map(|j| j.journal_id).unwrap_or(0),
        resume_usn: journal.map(|j| j.next_usn),
    })
}

/// Save what changed in each volume's index since the last save: appended to its cache's log, or the whole cache
/// when that log is due for folding in. Called every few minutes and on service stop, so the next start loads fast
/// and replays only a small journal tail.
pub fn save_caches() {
    let Some((catalog, indexed)) = SAVER.get() else { return };
    let mut saved_at = SAVED_AT.lock();
    let now = super::ntfs::CHANGES.load(Ordering::Relaxed);
    if now == *saved_at {
        return;
    }
    *saved_at = now;
    for vol in indexed {
        let Some(journal) = journal_state(vol.drive) else {
            continue;
        };
        // written straight from the live index under a read lock: searches go on, no copy of the index. Saved
        // with the position the watcher has applied, not the journal's end: the watcher trails the end, and
        // changes in between (a delete) would never be replayed.
        let catalog = catalog.read();
        if let Some((index, usn)) = catalog.volume(vol.drive).and_then(|i| Some((i, i.usn?))) {
            // under the read lock: the changes taken are exactly those up to `usn` (the watcher applies under the write lock)
            // the content index's share of those changes first: a position past them must not outlive them
            if !crate::contentindex::checkpoint() {
                *saved_at = u64::MAX; // tried again next time, changes or not
                continue;
            }
            let appended = index.take_unsaved().is_some_and(|c| matches!(cache::append(vol.drive, usn, &c), Ok(true)));
            if !appended {
                index.saved_whole(cache::save(vol.drive, vol.serial, journal.journal_id, usn, index.parts()).is_ok());
                let _ = crate::datestore::save(); // its changes are replayed from the log meanwhile
            }
        }
    }
}

fn spawn_cache_saver(catalog: Arc<RwLock<Catalog>>, indexed: Vec<IndexedVolume>) {
    *SAVED_AT.lock() = super::ntfs::CHANGES.load(Ordering::Relaxed);
    if SAVER.set((catalog, indexed)).is_err() {
        return; // one indexer per process
    }
    thread::spawn(|| loop {
        thread::sleep(CACHE_SAVE_INTERVAL);
        save_caches();
    });
}
