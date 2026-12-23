//! The decisions of a sensor OTA wave, without any I/O.
//!
//! `run_wave` (`sensors.rs`) talks to the gateway, keeps the clocks and the
//! roaming pins, and asks this module what each event means:
//!
//! - [`next`]: one sensor's queue entry and an event give the new entry, and
//!   what is left to do (record the result, start the verification).
//! - [`check`]: whether the wave goes on, ends, or makes room for others.
//! - [`settle`]: what becomes of an entry when the wave is over.
//! - [`recheck`]: which sensors are asked for their version again afterwards.

use super::sensors::{MAX_AUTO_RETRIES, PendingSensorOta, SensorState};
use crate::protocol::ows::SensorInfo;
use crate::protocol::packet::Packet;
use ows_host::host;
use ows_host::ota::{self, Outcome};
use std::collections::HashSet;
use std::time::Duration;

/// Maximum cooldown backoff cap (2 hours).
const MAX_COOLDOWN_SECS: u64 = 7200;
/// Battery threshold (mV) for retrying legacy `2 (refused)` outcomes before firmware splits status 5 (#87).
const LEGACY_LOW_BAT_RETRY_MV: f32 = 2150.0;
/// `OTA_DEFERRED_BATTERY` status code (openwyzesense#134).
const OTA_STATUS_DEFERRED_BATTERY: u8 = 5;
/// Offsets from here on ask for a relocation map or a delta stream, not for a position in the image.
const VIRTUAL_OFFSET: usize = 0x8000_0000;

/// What a wave's decisions depend on besides the sensor.
#[derive(Debug, Clone)]
pub(super) struct Rules {
    pub retry_battery_secs: u64,
    pub retry_rf_secs: u64,
    pub retry_crc_secs: u64,
    /// Wait for the sensor to confirm the new version after its reboot.
    pub verify: bool,
    /// Size of the wave's image.
    pub image_total: usize,
    /// The board the wave's image is for.
    pub board_id: u32,
}

/// What w2m knows about a sensor from its own reports.
#[derive(Debug, Clone, Default)]
pub(super) struct Known {
    pub info: Option<SensorInfo>,
    /// AON_BATMON raw byte: volts = raw / 32.
    pub battery_raw: Option<u8>,
}

/// Something that happened to one sensor of the wave.
#[derive(Debug, Clone)]
pub(super) enum SensorEvent {
    /// The gateway holds the offer.
    Staged,
    /// The gateway didn't take the offer.
    NotStaged,
    /// The sensor asked for a block. `need_offset` is the offset in its request.
    Progress { done: usize, total: usize, need_offset: Option<usize> },
    /// The sensor reported the end of its update.
    Finished { status: u8, detail_mv: Option<u16>, known: Known },
    /// No block request for too long in the middle of a transfer (#83).
    Stalled,
}

/// What is left to do after an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    /// Record the entry in the history with this outcome.
    Record(&'static str),
    /// Wait for the sensor to come back with the new version.
    Verify,
}

/// Whether an event changes this entry. A result always counts, even for an
/// entry that was cancelled or given up meanwhile.
fn concerns(item: &PendingSensorOta, event: &SensorEvent) -> bool {
    match event {
        SensorEvent::Staged | SensorEvent::NotStaged | SensorEvent::Progress { .. } => item.active(),
        SensorEvent::Stalled => item.state == SensorState::Updating,
        SensorEvent::Finished { .. } => true,
    }
}

/// The entry after `event`, and what is left to do.
pub(super) fn next(
    item: &PendingSensorOta,
    event: &SensorEvent,
    rules: &Rules,
    now: u64,
) -> (PendingSensorOta, Option<Action>) {
    let mut item = item.clone();
    if !concerns(&item, event) {
        return (item, None);
    }
    item.updated_at = now;
    let action = match event {
        SensorEvent::Staged => {
            item.state = SensorState::PendingCheckIn;
            item.message = None;
            None
        }
        SensorEvent::NotStaged => {
            item.state = SensorState::Refused;
            item.message = Some("the gateway didn't stage the offer".into());
            None
        }
        SensorEvent::Progress { done, total, need_offset } => {
            if item.state != SensorState::Updating
                && let Some(off) = *need_offset
            {
                if off > 0 && off < VIRTUAL_OFFSET {
                    item.resumed_offset = Some(off);
                } else if off >= VIRTUAL_OFFSET && *done > 0 {
                    item.resumed_offset = Some(*done);
                }
            }
            item.state = SensorState::Updating;
            item.done = item.done.max(*done);
            item.total = *total;
            item.message = None;
            None
        }
        SensorEvent::Finished { status: 0, .. } => Some(succeeded(&mut item, rules)),
        SensorEvent::Finished { status: 2, detail_mv, known } => {
            // One status for several reasons (#76): what the sensor reported before tells which.
            match why_refused(&item, rules.board_id, known) {
                Refusal::UpToDate(version) => {
                    item.state = SensorState::Done;
                    item.retry_after = None;
                    item.last_outcome = Some("up_to_date".into());
                    item.last_detail_mv = None;
                    item.message = Some(format!("Already up to date ({})", version));
                    Some(Action::Record("up_to_date"))
                }
                Refusal::OtherBoard(msg) => failed(&mut item, 2, *detail_mv, msg, None, now),
                Refusal::LowBattery(msg) => failed(&mut item, 2, *detail_mv, msg, Some(rules.retry_battery_secs), now),
                Refusal::Unknown => failed(&mut item, 2, *detail_mv, status_message(2, *detail_mv), None, now),
            }
        }
        SensorEvent::Finished { status, detail_mv, .. } => {
            let cooldown = match *status {
                OTA_STATUS_DEFERRED_BATTERY => Some(rules.retry_battery_secs),
                3 => Some(rules.retry_rf_secs),
                1 if !item.bad_crc_retried => Some(rules.retry_crc_secs),
                _ => None,
            };
            if *status == 1 && cooldown.is_some() {
                item.bad_crc_retried = true;
            }
            failed(&mut item, *status, *detail_mv, status_message(*status, *detail_mv), cooldown, now)
        }
        SensorEvent::Stalled => {
            let msg = "Transfer stalled (no block requests)".to_string();
            retry_or_end(&mut item, "stalled", SensorState::Failed, None, msg, Some(rules.retry_rf_secs), now)
        }
    };
    (item, action)
}

/// Applies `event` to the sensor's entry in the queue. Returns the new entry.
pub(super) fn apply(
    queue: &mut [PendingSensorOta],
    mac: &str,
    event: &SensorEvent,
    rules: &Rules,
    now: u64,
) -> Option<(PendingSensorOta, Option<Action>)> {
    let item = queue.iter_mut().find(|i| i.mac == mac && concerns(i, event))?;
    let (new, action) = next(item, event, rules, now);
    *item = new.clone();
    Some((new, action))
}

fn succeeded(item: &mut PendingSensorOta, rules: &Rules) -> Action {
    if item.total == 0 {
        item.total = rules.image_total;
    }
    item.done = item.total;
    item.retry_after = None;
    item.last_outcome = Some("ok".into());
    item.last_detail_mv = None;
    if rules.verify {
        item.state = SensorState::Verifying;
        item.message = Some("Rebooting into new firmware; waiting for confirmation…".into());
        Action::Verify
    } else {
        item.state = SensorState::Done;
        item.message = None;
        Action::Record("done")
    }
}

fn failed(
    item: &mut PendingSensorOta,
    status: u8,
    detail_mv: Option<u16>,
    msg: String,
    cooldown_secs: Option<u64>,
    now: u64,
) -> Option<Action> {
    retry_or_end(item, status_outcome_label(status), state_of(status), detail_mv, msg, cooldown_secs, now)
}

/// Another try after a cooldown that doubles each time, or the end: no
/// `cooldown_secs`, or no retries left (#87).
fn retry_or_end(
    item: &mut PendingSensorOta,
    outcome: &str,
    end: SensorState,
    detail_mv: Option<u16>,
    msg: String,
    cooldown_secs: Option<u64>,
    now: u64,
) -> Option<Action> {
    item.last_outcome = Some(outcome.into());
    item.last_detail_mv = detail_mv;
    if let Some(base) = cooldown_secs
        && item.retry_count < MAX_AUTO_RETRIES
    {
        let shift = (item.retry_count as u32).min(4);
        let wait = base.saturating_mul(1u64 << shift).min(MAX_COOLDOWN_SECS);
        item.retry_count += 1;
        item.state = SensorState::CoolingDown;
        item.retry_after = Some(now + wait);
        item.message = Some(format!("{} — retry {}/{} in {}s", msg, item.retry_count, MAX_AUTO_RETRIES, wait));
        return None;
    }
    item.state = end;
    item.retry_after = None;
    item.message = Some(msg);
    Some(Action::Record(if end == SensorState::Refused { "refused" } else { "failed" }))
}

enum Refusal {
    /// It runs this version.
    UpToDate(String),
    OtherBoard(String),
    LowBattery(String),
    Unknown,
}

/// Why a sensor answered with the general status 2 (#76).
fn why_refused(item: &PendingSensorOta, wave_board_id: u32, known: &Known) -> Refusal {
    if let Some(info) = &known.info {
        if item.target_version_u32.is_some_and(|t| info.version_u32 >= t) {
            return Refusal::UpToDate(info.version_string());
        }
        if info.board_id != 0 && wave_board_id != 0 && info.board_id != wave_board_id {
            return Refusal::OtherBoard(format!(
                "Board mismatch: sensor is {} ({:08X}), image is {:08X}",
                info.board_name().unwrap_or("unknown"),
                info.board_id,
                wave_board_id
            ));
        }
    }
    if let Some(raw) = known.battery_raw {
        let mv = (raw as f32) * (1000.0 / 32.0);
        if mv < LEGACY_LOW_BAT_RETRY_MV {
            return Refusal::LowBattery(format!("Battery too low for OTA ({:.2} V)", mv / 1000.0));
        }
    }
    Refusal::Unknown
}

/// Whether the wave goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Check {
    Continue,
    /// Nobody left to wait for, or a sensor left while no transfer runs: the rest is staged again.
    Leave,
    /// Nothing moves and others wait for this gateway (#72).
    Rotate,
}

/// `stalled`: the wave's sensors that stopped in the middle of a transfer.
/// `idle`: how long no sensor asked for a block or finished.
pub(super) fn check(
    queue: &[PendingSensorOta],
    gateway: &str,
    wave: &HashSet<String>,
    stalled: &HashSet<String>,
    idle: Duration,
    rotation_window: Duration,
) -> Check {
    let ours = |i: &PendingSensorOta| i.gateway == gateway && wave.contains(&i.mac);
    let wanted = queue.iter().any(|i| ours(i) && i.active());
    let updating = queue.iter().any(|i| ours(i) && i.state == SensorState::Updating);
    let left = wave.iter().any(|m| {
        queue
            .iter()
            .find(|i| &i.mac == m)
            .is_some_and(|i| i.gateway != gateway || i.state == SensorState::Stopped || stalled.contains(&i.mac))
    });
    let others_wait = queue.iter().any(|i| i.gateway == gateway && i.active() && !wave.contains(&i.mac));
    if !wanted || (left && !updating) {
        Check::Leave
    } else if !updating && others_wait && idle >= rotation_window {
        Check::Rotate
    } else {
        Check::Continue
    }
}

/// The gateway restarted in the middle of a wave: its offers are gone, and
/// roaming set its flags again without the update flag (#90). `enabled` is
/// `None` when nobody tracks the flags.
pub(super) fn lost_update_flag(enabled: Option<u32>) -> bool {
    enabled.is_some_and(|e| e & host::FLAG_OTA == 0)
}

/// How a wave ended, for [`settle`].
#[derive(Debug, Clone, Copy)]
pub(super) struct Ending {
    /// Every sensor finished or ran out of time; nothing cut the wave short.
    pub complete: bool,
    pub pending_timeout_secs: u64,
}

/// The entry of a wave's sensor once the wave is over. Its result was
/// applied by [`next`]; this handles the sensors without one. Returns the
/// history outcome to record.
pub(super) fn settle(item: &mut PendingSensorOta, outcome: &Outcome, ending: Ending, now: u64) -> Option<&'static str> {
    if !item.active() {
        return None;
    }
    let recorded = match outcome {
        Outcome::Done(_) => return None,
        Outcome::Refused => {
            item.state = SensorState::Refused;
            Some("refused")
        }
        Outcome::TimedOut if ending.complete || now.saturating_sub(item.created_at) >= ending.pending_timeout_secs => {
            item.state = SensorState::TimedOut;
            item.message = Some("Timed out waiting for sensor check-in".into());
            Some("timed_out")
        }
        Outcome::TimedOut => {
            // The wave ended early: the gateway's worker stages it again on its next turn.
            item.state = SensorState::Queued;
            item.message = None;
            None
        }
    };
    item.updated_at = now;
    recorded
}

/// Moves a rotated wave's sensors behind everyone who waits (#72).
pub(super) fn move_to_back(queue: &mut Vec<PendingSensorOta>, gateway: &str, wave: &HashSet<String>) {
    let (moved, mut rest): (Vec<_>, Vec<_>) = std::mem::take(queue)
        .into_iter()
        .partition(|i| i.gateway == gateway && i.state == SensorState::Queued && wave.contains(&i.mac));
    rest.extend(moved);
    *queue = rest;
}

/// What a finished sensor still needs once its wave is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Recheck {
    Nothing,
    /// Ask for its version again; its verification still runs.
    Ask,
    /// Its verification ran out of time while the wave kept the gateway
    /// busy: ask again and start a new one.
    AskAndVerify,
}

/// During a wave, a sensor's version report can collide with the next
/// sensor's transfer. Once the gateway is idle, a sensor without a confirmed
/// report of the new version since its update is asked again (#91).
pub(super) fn recheck(item: &PendingSensorOta, info: Option<&SensorInfo>) -> Recheck {
    let confirmed = info.is_some_and(|i| {
        i.reported_at >= item.updated_at && i.confirmed && item.target_version_u32.is_some_and(|t| i.version_u32 == t)
    });
    match item.state {
        SensorState::Verifying if !confirmed => Recheck::Ask,
        SensorState::Done if !confirmed => Recheck::AskAndVerify,
        _ => Recheck::Nothing,
    }
}

/// The sensor and the block offset in an `OTA_NEED` report.
pub(super) fn need_offset(packet: &host::Packet) -> Option<([u8; 8], usize)> {
    let r = packet.ows(host::OWS_SUB_OTA_NEED).filter(|r| r.len() >= 13)?;
    Some((r[..8].try_into().ok()?, u32::from_be_bytes([r[9], r[10], r[11], r[12]]) as usize))
}

/// A 15-byte `OTA_DONE` ends with a detail (openwyzesense#134) that
/// `ows-host` doesn't read: returns the 13-byte report it knows, and the
/// sensor with its detail.
pub(super) fn split_done_detail(packet: &host::Packet) -> Option<(host::Packet, ([u8; 8], u16))> {
    let r = packet.ows(host::OWS_SUB_OTA_DONE).filter(|r| r.len() >= 15)?;
    let mac: [u8; 8] = r[..8].try_into().ok()?;
    let detail = u16::from_be_bytes([r[13], r[14]]);
    let mut short = Vec::with_capacity(14);
    short.push(host::OWS_SUB_OTA_DONE);
    short.extend_from_slice(&r[..13]);
    let bytes = Packet::new_async((crate::protocol::ows::CMD_OWS_RESPONSE & 0xFF) as u8, short).to_bytes();
    Some((host::parse(&bytes)?, (mac, detail)))
}

fn status_outcome_label(status: u8) -> &'static str {
    match status {
        0 => "ok",
        1 => "bad_crc",
        2 => "refused",
        3 => "gave_up",
        4 => "flash_failed",
        OTA_STATUS_DEFERRED_BATTERY => "deferred_battery",
        _ => "failed",
    }
}

/// A sensor's reported status in words.
fn status_message(status: u8, detail_mv: Option<u16>) -> String {
    match status {
        2 => "it already runs this version or newer, is another board, or its battery is low".into(),
        4 => "flash write failed".into(),
        OTA_STATUS_DEFERRED_BATTERY => match detail_mv {
            Some(mv) => format!("deferred: battery low ({:.2} V)", mv as f64 / 1000.0),
            None => "deferred: battery low".into(),
        },
        _ => ota::status_text(status).to_string(),
    }
}

/// A sensor's reported status: 0 ok, 2 it turned the update down, else it failed.
fn state_of(status: u8) -> SensorState {
    match status {
        0 => SensorState::Done,
        2 => SensorState::Refused,
        _ => SensorState::Failed,
    }
}

#[cfg(test)]
mod tests {
    use super::super::ArtifactSource;
    use super::*;

    const GW: &str = "AAAA0001";
    const NOW: u64 = 1_000_000;
    const V_OLD: u32 = 0x0002_0100;
    const V_NEW: u32 = 0x0002_0200;
    const BOARD: u32 = 0x1234_5678;

    fn rules() -> Rules {
        Rules {
            retry_battery_secs: 3600,
            retry_rf_secs: 300,
            retry_crc_secs: 60,
            verify: true,
            image_total: 48_000,
            board_id: BOARD,
        }
    }

    fn item(mac: &str, state: SensorState) -> PendingSensorOta {
        PendingSensorOta {
            id: 1,
            mac: mac.into(),
            board: "contact-v1".into(),
            product: "contact-v1".into(),
            gateway: GW.into(),
            from_version: None,
            from_version_u32: Some(V_OLD),
            target_version: "0.2.2".into(),
            target_version_u32: Some(V_NEW),
            artifact_source: ArtifactSource::CatalogRelease { repo: "a/b".into(), version: "0.2.2".into() },
            rule_source: "test".into(),
            legacy_button_hint: false,
            state,
            done: 0,
            total: 0,
            message: Some("old message".into()),
            retry_count: 0,
            bad_crc_retried: false,
            retry_after: None,
            last_outcome: None,
            last_detail_mv: None,
            resumed_offset: None,
            created_at: NOW - 100,
            updated_at: NOW - 50,
        }
    }

    fn info(version_u32: u32, board_id: u32, confirmed: bool, reported_at: u64) -> SensorInfo {
        SensorInfo {
            mac: "777B0001".into(),
            schema: 1,
            slot: Some(1),
            confirmed,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 1,
            version_u32,
            board_id,
            rssi: -60,
            reported_at,
        }
    }

    fn finished(status: u8) -> SensorEvent {
        SensorEvent::Finished { status, detail_mv: None, known: Known::default() }
    }

    fn progress(done: usize, need_offset: Option<usize>) -> SensorEvent {
        SensorEvent::Progress { done, total: 48_000, need_offset }
    }

    fn set(macs: &[&str]) -> HashSet<String> {
        macs.iter().map(|m| m.to_string()).collect()
    }

    // --- next: one sensor, one event ---

    #[test]
    fn a_staged_offer_waits_for_the_check_in() {
        let (n, a) = next(&item("A", SensorState::Queued), &SensorEvent::Staged, &rules(), NOW);
        assert_eq!((n.state, n.message, n.updated_at, a), (SensorState::PendingCheckIn, None, NOW, None));
    }

    #[test]
    fn an_offer_the_gateway_does_not_take_is_refused() {
        let (n, a) = next(&item("A", SensorState::Queued), &SensorEvent::NotStaged, &rules(), NOW);
        assert_eq!((n.state, a), (SensorState::Refused, None));
        assert_eq!(n.message.as_deref(), Some("the gateway didn't stage the offer"));
    }

    #[test]
    fn block_requests_start_the_transfer_and_never_count_back() {
        let (n, a) = next(&item("A", SensorState::PendingCheckIn), &progress(4096, Some(0)), &rules(), NOW);
        assert_eq!((n.state, n.done, n.total, n.message.clone(), a), (SensorState::Updating, 4096, 48_000, None, None));
        assert_eq!(n.resumed_offset, None, "started from the beginning");
        let (n, _) = next(&n, &progress(2048, Some(2048)), &rules(), NOW + 1);
        assert_eq!((n.done, n.updated_at), (4096, NOW + 1));
        assert_eq!(n.resumed_offset, None, "only the first request tells where it resumed");
    }

    #[test]
    fn the_first_request_tells_where_a_transfer_resumed() {
        let resumed = |done, off| {
            next(&item("A", SensorState::PendingCheckIn), &progress(done, off), &rules(), NOW).0.resumed_offset
        };
        assert_eq!(resumed(8192, Some(8192)), Some(8192));
        assert_eq!(resumed(8192, Some(VIRTUAL_OFFSET - 1)), Some(VIRTUAL_OFFSET - 1));
        assert_eq!(resumed(8192, Some(VIRTUAL_OFFSET)), Some(8192), "a virtual offset: the bytes done count");
        assert_eq!(resumed(0, Some(VIRTUAL_OFFSET)), None);
        assert_eq!(resumed(8192, None), None);
    }

    #[test]
    fn late_events_leave_a_finished_or_cancelled_entry_alone() {
        for state in [SensorState::Stopped, SensorState::Done, SensorState::CoolingDown, SensorState::Verifying] {
            let before = item("A", state);
            for event in [SensorEvent::Staged, SensorEvent::NotStaged, progress(4096, None), SensorEvent::Stalled] {
                assert_eq!(next(&before, &event, &rules(), NOW), (before.clone(), None), "{state:?} {event:?}");
            }
        }
        let waiting = item("A", SensorState::PendingCheckIn);
        assert_eq!(next(&waiting, &SensorEvent::Stalled, &rules(), NOW), (waiting.clone(), None));
    }

    #[test]
    fn a_result_counts_even_after_a_stall() {
        // The sensor went quiet, w2m gave up waiting, and then it reported success after all.
        let mut cooling = item("A", SensorState::CoolingDown);
        cooling.retry_after = Some(NOW + 300);
        let (n, a) = next(&cooling, &finished(0), &rules(), NOW);
        assert_eq!((n.state, n.retry_after, a), (SensorState::Verifying, None, Some(Action::Verify)));
    }

    #[test]
    fn success_leads_to_the_verification_or_ends() {
        let mut before = item("A", SensorState::Updating);
        before.last_detail_mv = Some(2000);
        let (n, a) = next(&before, &finished(0), &rules(), NOW);
        assert_eq!((n.state, a), (SensorState::Verifying, Some(Action::Verify)));
        assert_eq!((n.done, n.total), (48_000, 48_000), "nothing was sent: the image's size");
        assert_eq!((n.last_outcome.as_deref(), n.last_detail_mv), (Some("ok"), None));

        before.total = 50_000;
        let (n, a) = next(&before, &finished(0), &Rules { verify: false, ..rules() }, NOW);
        assert_eq!((n.state, n.message, a), (SensorState::Done, None, Some(Action::Record("done"))));
        assert_eq!((n.done, n.total), (50_000, 50_000));
    }

    #[test]
    fn recoverable_failures_are_tried_again_after_their_cooldown() {
        let after = |event: &SensorEvent| next(&item("A", SensorState::Updating), event, &rules(), NOW);
        for (event, wait, outcome) in [
            (finished(1), 60, "bad_crc"),
            (finished(3), 300, "gave_up"),
            (finished(5), 3600, "deferred_battery"),
            (SensorEvent::Stalled, 300, "stalled"),
        ] {
            let (n, a) = after(&event);
            assert_eq!((n.state, a), (SensorState::CoolingDown, None), "{outcome}");
            assert_eq!((n.retry_after, n.retry_count), (Some(NOW + wait), 1), "{outcome}");
            assert_eq!(n.last_outcome.as_deref(), Some(outcome));
            assert!(n.message.unwrap().ends_with(&format!("retry 1/{MAX_AUTO_RETRIES} in {wait}s")));
        }
        for (status, outcome) in [(4, "flash_failed"), (9, "failed")] {
            let (n, a) = after(&finished(status));
            assert_eq!((n.state, a), (SensorState::Failed, Some(Action::Record("failed"))), "{outcome}");
            assert_eq!((n.retry_after, n.last_outcome.as_deref()), (None, Some(outcome)));
        }
    }

    #[test]
    fn a_bad_crc_is_tried_again_only_once() {
        let (n, _) = next(&item("A", SensorState::Updating), &finished(1), &rules(), NOW);
        assert!(n.bad_crc_retried);
        let (n, a) = next(&n, &finished(1), &rules(), NOW);
        assert_eq!((n.state, a), (SensorState::Failed, Some(Action::Record("failed"))));
    }

    #[test]
    fn the_cooldown_doubles_up_to_two_hours_and_then_gives_up() {
        let mut it = item("A", SensorState::Updating);
        for wait in [2000, 4000, 7200, 7200] {
            it.state = SensorState::Updating;
            let (n, a) = next(&it, &SensorEvent::Stalled, &Rules { retry_rf_secs: 2000, ..rules() }, NOW);
            assert_eq!((n.retry_after, a), (Some(NOW + wait), None));
            it = n;
        }
        it.state = SensorState::Updating;
        let (n, a) = next(&it, &SensorEvent::Stalled, &rules(), NOW);
        assert_eq!((n.state, n.retry_after, a), (SensorState::Failed, None, Some(Action::Record("failed"))));
        assert_eq!(n.message.as_deref(), Some("Transfer stalled (no block requests)"));
    }

    #[test]
    fn the_battery_level_of_a_deferral_is_kept() {
        let event = SensorEvent::Finished { status: 5, detail_mv: Some(2050), known: Known::default() };
        let (n, _) = next(&item("A", SensorState::Updating), &event, &rules(), NOW);
        assert_eq!(n.last_detail_mv, Some(2050));
        assert!(n.message.unwrap().starts_with("deferred: battery low (2.05 V)"));
    }

    #[test]
    fn a_general_refusal_is_explained_by_what_the_sensor_reported() {
        let refused = |info: Option<SensorInfo>, battery_raw| {
            let event = SensorEvent::Finished { status: 2, detail_mv: None, known: Known { info, battery_raw } };
            next(&item("A", SensorState::Updating), &event, &rules(), NOW)
        };
        // It runs the version already: fine, whatever its battery says.
        let (n, a) = refused(Some(info(V_NEW, BOARD, true, NOW)), Some(60));
        assert_eq!((n.state, a), (SensorState::Done, Some(Action::Record("up_to_date"))));
        assert!(n.message.unwrap().starts_with("Already up to date"));
        // Another board: no retry.
        let (n, a) = refused(Some(info(V_OLD, BOARD + 1, true, NOW)), Some(60));
        assert_eq!((n.state, a), (SensorState::Refused, Some(Action::Record("refused"))));
        assert!(n.message.unwrap().starts_with("Board mismatch"));
        // An unknown board (0) says nothing; 68/32 V = 2125 mV is low: tried again later.
        let (n, a) = refused(Some(info(V_OLD, 0, true, NOW)), Some(68));
        assert_eq!((n.state, n.retry_after, a), (SensorState::CoolingDown, Some(NOW + 3600), None));
        // 69/32 V = 2156 mV is not, and neither is an unknown battery.
        for raw in [Some(69), None] {
            let (n, a) = refused(None, raw);
            assert_eq!((n.state, a), (SensorState::Refused, Some(Action::Record("refused"))));
            assert_eq!(n.last_outcome.as_deref(), Some("refused"));
        }
    }

    #[test]
    fn apply_changes_only_the_sensor_it_is_about() {
        let mut q = vec![item("A", SensorState::Queued), item("B", SensorState::Queued)];
        let (new, _) = apply(&mut q, "B", &SensorEvent::Staged, &rules(), NOW).unwrap();
        assert_eq!((q[0].state, q[1].state), (SensorState::Queued, SensorState::PendingCheckIn));
        assert_eq!(new, q[1]);
        assert!(apply(&mut q, "C", &SensorEvent::Staged, &rules(), NOW).is_none());
        // An older, finished entry of the same sensor is passed over.
        let mut q = vec![item("A", SensorState::Failed), item("A", SensorState::Queued)];
        apply(&mut q, "A", &SensorEvent::Staged, &rules(), NOW).unwrap();
        assert_eq!((q[0].state, q[1].state), (SensorState::Failed, SensorState::PendingCheckIn));
    }

    // --- check: does the wave go on ---

    const WINDOW: Duration = Duration::from_secs(60);

    fn check_idle(queue: &[PendingSensorOta], stalled: &[&str], idle: u64) -> Check {
        check(queue, GW, &set(&["A", "B"]), &set(stalled), Duration::from_secs(idle), WINDOW)
    }

    #[test]
    fn a_wave_goes_on_while_somebody_is_waited_for() {
        let q = [item("A", SensorState::PendingCheckIn), item("B", SensorState::Done)];
        assert_eq!(check_idle(&q, &[], 9999), Check::Continue, "nobody else waits for the gateway");
        let q = [item("A", SensorState::Done), item("B", SensorState::Verifying)];
        assert_eq!(check_idle(&q, &[], 0), Check::Leave);
    }

    #[test]
    fn a_sensor_that_left_ends_the_wave_once_no_transfer_runs() {
        let mut roamed = item("A", SensorState::PendingCheckIn);
        roamed.gateway = "AAAA0002".into();
        for gone in [roamed, item("A", SensorState::Stopped)] {
            let waiting = [gone.clone(), item("B", SensorState::PendingCheckIn)];
            assert_eq!(check_idle(&waiting, &[], 0), Check::Leave);
            let transferring = [gone, item("B", SensorState::Updating)];
            assert_eq!(check_idle(&transferring, &[], 0), Check::Continue);
        }
        let q = [item("A", SensorState::CoolingDown), item("B", SensorState::PendingCheckIn)];
        assert_eq!(check_idle(&q, &["A"], 0), Check::Leave, "stalled");
        assert_eq!(check_idle(&q, &[], 0), Check::Continue, "cooling down after its own report");
    }

    #[test]
    fn an_idle_wave_makes_room_for_others() {
        let other = item("C", SensorState::Queued);
        let q = [item("A", SensorState::PendingCheckIn), other.clone()];
        assert_eq!(check_idle(&q, &[], 59), Check::Continue);
        assert_eq!(check_idle(&q, &[], 60), Check::Rotate);
        let q = [item("A", SensorState::Updating), other.clone()];
        assert_eq!(check_idle(&q, &[], 60), Check::Continue, "a transfer runs");
        let mut elsewhere = other;
        elsewhere.gateway = "AAAA0002".into();
        let q = [item("A", SensorState::PendingCheckIn), elsewhere];
        assert_eq!(check_idle(&q, &[], 60), Check::Continue, "it waits for another gateway");
    }

    #[test]
    fn a_restarted_gateway_is_noticed_by_its_flags() {
        // #90: roaming set the flags again, without the update flag.
        assert!(lost_update_flag(Some(!host::FLAG_OTA)));
        assert!(lost_update_flag(Some(0)));
        assert!(!lost_update_flag(Some(host::FLAG_OTA)));
        assert!(!lost_update_flag(None), "nobody tracks this gateway's flags");
    }

    // --- settle: the wave is over ---

    const EARLY: Ending = Ending { complete: false, pending_timeout_secs: 1000 };

    #[test]
    fn a_wave_cut_short_queues_its_sensors_again() {
        // #90: the gateway restarted; the worker stages them again.
        for state in [SensorState::Queued, SensorState::PendingCheckIn, SensorState::Updating] {
            let mut it = item("A", state);
            assert_eq!(settle(&mut it, &Outcome::TimedOut, EARLY, NOW), None);
            assert_eq!((it.state, it.message, it.updated_at), (SensorState::Queued, None, NOW));
        }
    }

    #[test]
    fn a_sensor_that_never_came_times_out() {
        let mut it = item("A", SensorState::PendingCheckIn);
        assert_eq!(settle(&mut it, &Outcome::TimedOut, Ending { complete: true, ..EARLY }, NOW), Some("timed_out"));
        assert_eq!(it.state, SensorState::TimedOut);
        // Also when the wave was cut short but its time is up (created 100 s ago).
        let mut it = item("A", SensorState::PendingCheckIn);
        let ending = Ending { complete: false, pending_timeout_secs: 100 };
        assert_eq!(settle(&mut it, &Outcome::TimedOut, ending, NOW), Some("timed_out"));
    }

    #[test]
    fn settling_keeps_results_that_are_there() {
        let mut it = item("A", SensorState::Queued);
        assert_eq!(settle(&mut it, &Outcome::Refused, EARLY, NOW), Some("refused"));
        assert_eq!(it.state, SensorState::Refused);
        for state in [SensorState::Verifying, SensorState::CoolingDown, SensorState::Stopped, SensorState::Refused] {
            for outcome in [Outcome::Done(0), Outcome::Refused, Outcome::TimedOut] {
                let before = item("A", state);
                let mut it = before.clone();
                assert_eq!(settle(&mut it, &outcome, EARLY, NOW), None);
                assert_eq!(it, before);
            }
        }
    }

    #[test]
    fn a_rotated_wave_goes_behind_the_others() {
        let mut elsewhere = item("B", SensorState::Queued);
        elsewhere.gateway = "AAAA0002".into();
        let mut q = vec![
            item("A", SensorState::Queued),
            elsewhere,
            item("C", SensorState::Queued),
            item("D", SensorState::Done),
            item("E", SensorState::Queued),
        ];
        move_to_back(&mut q, GW, &set(&["A", "B", "C", "D"]));
        let order: Vec<&str> = q.iter().map(|i| i.mac.as_str()).collect();
        assert_eq!(order, ["B", "D", "E", "A", "C"]);
    }

    // --- recheck: after the wave (#91) ---

    #[test]
    fn unconfirmed_sensors_are_asked_again_after_the_wave() {
        let verifying = item("A", SensorState::Verifying);
        let done = item("A", SensorState::Done);
        let since = verifying.updated_at;
        for poor in [
            None,
            Some(info(V_NEW, BOARD, true, since - 1)), // from before the update
            Some(info(V_NEW, BOARD, false, since)),    // still on probation
            Some(info(V_OLD, BOARD, true, since)),     // the old version
        ] {
            assert_eq!(recheck(&verifying, poor.as_ref()), Recheck::Ask, "{poor:?}");
            assert_eq!(recheck(&done, poor.as_ref()), Recheck::AskAndVerify, "{poor:?}");
        }
        let good = info(V_NEW, BOARD, true, since);
        assert_eq!(recheck(&verifying, Some(&good)), Recheck::Nothing);
        assert_eq!(recheck(&done, Some(&good)), Recheck::Nothing);
        for state in [SensorState::Queued, SensorState::CoolingDown, SensorState::Failed, SensorState::Verified] {
            assert_eq!(recheck(&item("A", state), None), Recheck::Nothing, "{state:?}");
        }
    }

    // --- packets ---

    fn report(payload: &[u8]) -> host::Packet {
        let cmd = (crate::protocol::ows::CMD_OWS_RESPONSE & 0xFF) as u8;
        host::parse(&Packet::new_async(cmd, payload.to_vec()).to_bytes()).unwrap()
    }

    #[test]
    fn a_result_with_a_detail_is_split() {
        let mut p = vec![host::OWS_SUB_OTA_DONE];
        p.extend_from_slice(b"777B0001");
        p.extend_from_slice(&[5, 0, 0, 0, 0]);
        assert!(split_done_detail(&report(&p)).is_none(), "the short report has none");
        let short = p.clone();
        p.extend_from_slice(&2050u16.to_be_bytes());
        let (packet, detail) = split_done_detail(&report(&p)).unwrap();
        assert_eq!(detail, (*b"777B0001", 2050));
        assert_eq!(packet.payload, short);
    }

    #[test]
    fn the_offset_of_a_block_request_is_read() {
        let mut p = vec![host::OWS_SUB_OTA_NEED];
        p.extend_from_slice(b"777B0001");
        p.push(1);
        p.extend_from_slice(&[0x00, 0x01, 0x02]);
        assert_eq!(need_offset(&report(&p)), None, "too short");
        p.push(0x03);
        assert_eq!(need_offset(&report(&p)), Some((*b"777B0001", 0x0001_0203)));
    }
}
