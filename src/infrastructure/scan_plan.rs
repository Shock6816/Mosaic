//! How the volumes that need a full scan are shared out: at the same time when they are on different physical
//! disks, one after another when they share one (two scans on one hard disk are slower than either alone).

use std::collections::BTreeMap;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{CreateFileW, GetDiskFreeSpaceExW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING};
use windows_sys::Win32::System::Registry::{RegGetValueW, RegSetKeyValueW, HKEY, HKEY_LOCAL_MACHINE, REG_DWORD, RRF_RT_REG_DWORD, RRF_SUBKEY_WOW6464KEY};
use windows_sys::Win32::System::IO::DeviceIoControl;

/// A volume to scan: the physical disks it lies on (`None`: Windows wouldn't say) and how much it holds.
pub struct Volume {
    pub drive: char,
    pub disks: Option<Vec<u32>>,
    pub used: u64,
}

/// Drives scanned one after another.
pub type Lane = Vec<char>;
/// Lanes that may run at the same time. Stages run one after another.
pub type Stage = Vec<Lane>;

pub fn plan(volumes: &[Volume], parallel: bool) -> Vec<Stage> {
    let mut volumes: Vec<&Volume> = volumes.iter().collect();
    volumes.sort_by_key(|v| v.drive);
    if volumes.is_empty() {
        return Vec::new();
    }
    if !parallel {
        return vec![vec![volumes.iter().map(|v| v.drive).collect()]];
    }
    // volumes that share any disk, directly or through a spanned volume, end up in one group
    let mut groups: Vec<(Vec<u32>, Vec<&Volume>)> = Vec::new();
    let mut unknown: Lane = Vec::new();
    for v in volumes {
        let Some(disks) = v.disks.as_ref().filter(|d| !d.is_empty()) else {
            unknown.push(v.drive);
            continue;
        };
        let (touching, rest): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| g.0.iter().any(|d| disks.contains(d)));
        groups = rest;
        let mut joined = (disks.clone(), vec![v]);
        for (d, vs) in touching {
            joined.0.extend(d);
            joined.1.extend(vs);
        }
        groups.push(joined);
    }
    let mut lanes: Vec<(bool, u64, Lane)> = groups
        .into_iter()
        .map(|(_, mut vs)| {
            vs.sort_by_key(|v| v.drive);
            let lane: Lane = vs.iter().map(|v| v.drive).collect();
            (lane.contains(&'C'), vs.iter().map(|v| v.used).sum(), lane)
        })
        .collect();
    // the system drive first (it's what gets searched first), then the longest, so no long one is left for last
    lanes.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
    let mut stages = Vec::new();
    if !lanes.is_empty() {
        stages.push(lanes.into_iter().map(|l| l.2).collect());
    }
    if !unknown.is_empty() {
        stages.push(vec![unknown]); // could be on any of those disks: on its own
    }
    stages
}

/// Run `scan` for every drive of `stages`, at most `at_once` at a time, handing each result to `done` on the calling
/// thread as it arrives.
pub fn run<T: Send>(stages: Vec<Stage>, at_once: usize, scan: impl Fn(char) -> T + Sync, mut done: impl FnMut(char, T)) {
    for stage in stages {
        let workers = at_once.max(1).min(stage.len());
        let waiting = parking_lot::Mutex::new(std::collections::VecDeque::from(stage));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            for _ in 0..workers {
                let (tx, waiting, scan) = (tx.clone(), &waiting, &scan);
                s.spawn(move || loop {
                    let next = waiting.lock().pop_front(); // the lock is let go before the scan
                    let Some(lane) = next else { break };
                    for drive in lane {
                        let _ = tx.send((drive, scan(drive)));
                    }
                });
            }
            drop(tx);
            for (drive, result) in rx {
                done(drive, result);
            }
        });
    }
}

/// The volumes being read right now, and how many entries each has so far: what the status bar shows.
#[derive(Default)]
pub struct InProgress(parking_lot::Mutex<BTreeMap<char, Arc<AtomicUsize>>>);

impl InProgress {
    /// `drive` is being read; its entry count goes into the returned counter.
    pub fn begin(&self, drive: char) -> Arc<AtomicUsize> {
        let counter = Arc::<AtomicUsize>::default();
        self.0.lock().insert(drive, counter.clone());
        counter
    }
    pub fn end(&self, drive: char) {
        self.0.lock().remove(&drive);
    }
    pub fn entries(&self) -> usize {
        self.0.lock().values().map(|c| c.load(Ordering::Relaxed)).sum()
    }
    /// `C: G: K:`, or empty.
    pub fn label(&self) -> String {
        self.0.lock().keys().map(|d| format!("{d}:")).collect::<Vec<_>>().join(" ")
    }
}

fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

/// The physical disks under `drive`, `None` when Windows won't say.
pub fn disks_of(drive: char) -> Option<Vec<u32>> {
    const IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS: u32 = 0x0056_0000;
    let path = wide(&format!(r"\\.\{drive}:"));
    // SAFETY: a handle opened here without read or write access (enough for this question), closed once; the
    // output buffer is as large as the call is told.
    unsafe {
        let volume = CreateFileW(path.as_ptr(), 0, FILE_SHARE_READ | FILE_SHARE_WRITE, null(), OPEN_EXISTING, 0, null_mut());
        if volume == INVALID_HANDLE_VALUE {
            return None;
        }
        // VOLUME_DISK_EXTENTS: a count (padded to 8), then 24 bytes an extent starting with its disk number
        let mut out = [0u64; 1 + 3 * 64];
        let mut got = 0u32;
        let ok = DeviceIoControl(volume, IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS, null(), 0, out.as_mut_ptr().cast(), std::mem::size_of_val(&out) as u32, &mut got, null_mut());
        CloseHandle(volume);
        if ok == 0 {
            return None;
        }
        let count = (out[0] as u32 as usize).min(64);
        let mut disks: Vec<u32> = (0..count).map(|k| out[1 + 3 * k] as u32).collect();
        disks.sort_unstable();
        disks.dedup();
        Some(disks)
    }
}

/// Bytes in use on `drive`: how long its scan is likely to take, roughly.
pub fn used_on(drive: char) -> u64 {
    let root = wide(&format!("{drive}:\\"));
    let (mut total, mut free) = (0u64, 0u64);
    // SAFETY: a null-terminated path and valid out-pointers.
    let ok = unsafe { GetDiskFreeSpaceExW(root.as_ptr(), null_mut(), &mut total, &mut free) };
    if ok == 0 { 0 } else { total.saturating_sub(free) }
}

/// Whether separate disks are scanned at the same time. On unless switched off.
pub fn parallel() -> bool {
    read_choice(HKEY_LOCAL_MACHINE, KEY)
}

/// Needs an administrator: the choice is the machine's, the service's scan reads it.
pub fn set_parallel(on: bool) -> Result<(), String> {
    write_choice(HKEY_LOCAL_MACHINE, KEY, on)
}

const KEY: &str = r"SOFTWARE\Mosaic";

const VALUE: &str = "ParallelScan";

fn read_choice(root: HKEY, key: &str) -> bool {
    let (mut value, mut size) = (1u32, 4u32);
    // SAFETY: null-terminated names and a 4-byte buffer for a DWORD.
    let found = unsafe { RegGetValueW(root, wide(key).as_ptr(), wide(VALUE).as_ptr(), RRF_RT_REG_DWORD | RRF_SUBKEY_WOW6464KEY, null_mut(), (&mut value as *mut u32).cast(), &mut size) } == 0;
    !found || value != 0
}

fn write_choice(root: HKEY, key: &str, on: bool) -> Result<(), String> {
    let value = on as u32;
    // SAFETY: null-terminated names and a 4-byte DWORD; the key is created if it isn't there.
    let code = unsafe { RegSetKeyValueW(root, wide(key).as_ptr(), wide(VALUE).as_ptr(), REG_DWORD, (&value as *const u32).cast(), 4) };
    if code == 0 { Ok(()) } else { Err(std::io::Error::from_raw_os_error(code as i32).to_string()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::time::Duration;

    fn vol(drive: char, disks: &[u32], used: u64) -> Volume {
        Volume { drive, disks: Some(disks.to_vec()), used }
    }
    fn lanes(stage: &[&str]) -> Stage {
        stage.iter().map(|l| l.chars().collect()).collect()
    }

    #[test]
    fn each_physical_disk_is_a_lane_system_drive_first_then_the_fullest() {
        let v = [vol('C', &[4], 600), vol('F', &[0], 550), vol('G', &[5], 2000), vol('K', &[3], 4900)];
        assert_eq!(plan(&v, true), [lanes(&["C", "K", "G", "F"])]);
    }

    #[test]
    fn partitions_of_one_disk_share_a_lane() {
        let v = [vol('C', &[0], 100), vol('D', &[1], 900), vol('E', &[0], 100)];
        assert_eq!(plan(&v, true), [lanes(&["CE", "D"])]);
    }

    #[test]
    fn a_volume_spanning_disks_joins_everything_on_them() {
        let v = [vol('D', &[1], 1), vol('E', &[2], 1), vol('F', &[1, 2], 1), vol('G', &[3], 1)];
        assert_eq!(plan(&v, true), [lanes(&["DEF", "G"])]);
    }

    #[test]
    fn a_volume_on_unknown_disks_waits_until_the_others_are_done() {
        let v = [vol('C', &[0], 1), Volume { drive: 'H', disks: None, used: 9 }, vol('D', &[1], 1), Volume { drive: 'X', disks: Some(vec![]), used: 9 }];
        assert_eq!(plan(&v, true), [lanes(&["C", "D"]), lanes(&["HX"])]);
    }

    #[test]
    fn serial_is_one_lane_in_letter_order() {
        let v = [vol('K', &[3], 4900), vol('C', &[4], 600), vol('G', &[5], 2000)];
        assert_eq!(plan(&v, false), [lanes(&["CGK"])]);
        assert!(plan(&[], false).is_empty() && plan(&[], true).is_empty());
    }

    /// Runs `stages` with a scan that takes a moment; returns (drives seen, most at once, overlapping pairs).
    fn observe(stages: Vec<Stage>, at_once: usize) -> (String, usize, HashSet<(char, char)>) {
        let state = Mutex::new((Vec::<char>::new(), 0usize, HashSet::new()));
        let mut seen = Vec::new();
        run(
            stages,
            at_once,
            |d| {
                {
                    let mut s = state.lock().unwrap();
                    for o in s.0.clone() {
                        s.2.insert((o.min(d), o.max(d)));
                    }
                    s.0.push(d);
                    s.1 = s.1.max(s.0.len());
                }
                std::thread::sleep(Duration::from_millis(120));
                state.lock().unwrap().0.retain(|&o| o != d);
                d.to_ascii_lowercase()
            },
            |d, out| {
                assert_eq!(out, d.to_ascii_lowercase());
                seen.push(d);
            },
        );
        seen.sort_unstable();
        let s = state.into_inner().unwrap();
        (seen.into_iter().collect(), s.1, s.2)
    }

    #[test]
    fn lanes_overlap_and_a_lane_never_overlaps_itself() {
        let (seen, most, together) = observe(vec![lanes(&["CE", "D", "F"])], 4);
        assert_eq!(seen, "CDEF");
        assert_eq!(most, 3);
        assert!(!together.contains(&('C', 'E')));
    }

    #[test]
    fn no_more_than_the_limit_run_at_once() {
        let (seen, most, _) = observe(vec![lanes(&["C", "D", "E", "F", "G"])], 2);
        assert_eq!((seen.as_str(), most), ("CDEFG", 2));
    }

    #[test]
    fn a_later_stage_starts_after_the_earlier_one_ended() {
        let (seen, _, together) = observe(vec![lanes(&["C", "D"]), lanes(&["H"])], 4);
        assert_eq!(seen, "CDH");
        assert_eq!(together, HashSet::from([('C', 'D')]));
    }

    #[test]
    fn progress_adds_up_over_the_drives_being_read() {
        let p = InProgress::default();
        let (k, c) = (p.begin('K'), p.begin('C'));
        k.store(30, Ordering::Relaxed);
        c.store(12, Ordering::Relaxed);
        assert_eq!((p.entries(), p.label().as_str()), (42, "C: K:"));
        p.end('C');
        assert_eq!((p.entries(), p.label().as_str()), (30, "K:"));
    }

    #[test]
    fn windows_names_the_disk_under_the_system_drive() {
        let system = std::env::var("SystemDrive").unwrap().chars().next().unwrap();
        assert!(disks_of(system).is_some_and(|d| !d.is_empty()));
        assert!(used_on(system) > 0);
    }

    #[test]
    fn the_choice_is_parallel_until_it_is_switched_off_and_is_kept() {
        use windows_sys::Win32::System::Registry::{RegDeleteTreeW, HKEY_CURRENT_USER};
        let key = format!(r"Software\Mosaic\ScanTest-{}", std::process::id());
        let wide: Vec<u16> = key.encode_utf16().chain(Some(0)).collect();
        struct Gone(Vec<u16>);
        impl Drop for Gone {
            fn drop(&mut self) {
                unsafe { RegDeleteTreeW(HKEY_CURRENT_USER, self.0.as_ptr()) };
            }
        }
        let _gone = Gone(wide);
        assert!(read_choice(HKEY_CURRENT_USER, &key));
        write_choice(HKEY_CURRENT_USER, &key, false).unwrap();
        assert!(!read_choice(HKEY_CURRENT_USER, &key));
        write_choice(HKEY_CURRENT_USER, &key, true).unwrap();
        assert!(read_choice(HKEY_CURRENT_USER, &key));
    }
}
