//! Tests for the `wal` module.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use std::time::Duration;

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Rec {
    n: String,
    v: i64,
}

fn open(dir: &Path) -> WalWriter {
    WalWriter::open(dir, "metrics", WalSyncMode::Always, Duration::from_secs(0)).unwrap()
}

#[test]
fn positions_are_ordered_across_records() {
    let d = tmp();
    let mut w = open(d.path());
    let mut last = WalPosition::START;
    for i in 0..50 {
        let p = w
            .append(&Rec {
                n: format!("r{i}"),
                v: i,
            })
            .unwrap();
        assert!(p > last, "positions must increase: {p} then {last}");
        last = p;
    }
}

#[test]
fn round_trips_records() {
    let d = tmp();
    let mut w = open(d.path());
    let written: Vec<Rec> = (0..20)
        .map(|i| Rec {
            n: format!("r{i}"),
            v: i * 7,
        })
        .collect();
    for r in &written {
        w.append(r).unwrap();
    }
    let pos = w.position();
    drop(w);

    let mut seen = Vec::new();
    let stats =
        replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r)).unwrap();
    assert_eq!(seen, written);
    assert_eq!(stats.records, 20);
    assert_eq!(stats.skipped, 0);
    assert!(pos > WalPosition::START);
}

/// The crash-after-rename case: a record at or below the commit point is
/// already covered by a block, so replaying it would duplicate data.
#[test]
fn replay_skips_records_covered_by_the_commit_point() {
    let d = tmp();
    let mut w = open(d.path());
    for i in 0..10 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    let after_five = w.position();
    w.sync().unwrap();
    drop(w);

    // Simulate "five records were flushed into a block": commit at the
    // position covering the fifth.
    commit_position(d.path(), "metrics", after_five).unwrap();
    let commit = read_commit(d.path(), "metrics");
    let mut seen = Vec::new();
    let stats = replay::<Rec, _>(d.path(), "metrics", commit, |r| seen.push(r)).unwrap();
    assert!(
        seen.is_empty(),
        "everything was committed, nothing should replay: {seen:?}"
    );
    assert!(stats.skipped > 0, "records must be counted as skipped");
}

/// The record right after the commit point is not covered by it. A commit
/// position is the end of the last covered record, and replay must label
/// records the same way, or the first uncommitted record shares the commit's
/// number and is skipped.
#[test]
fn replay_keeps_the_record_immediately_after_the_commit_point() {
    let d = tmp();
    let mut w = open(d.path());
    let mut after = Vec::new();
    for i in 0..5 {
        after.push(
            w.append(&Rec {
                n: format!("r{i}"),
                v: i,
            })
            .unwrap(),
        );
    }
    w.sync().unwrap();
    drop(w);

    // Every prefix of the log, committed, must replay exactly the rest.
    for covered in 0..=5usize {
        let commit = if covered == 0 {
            WalPosition::START
        } else {
            after[covered - 1]
        };
        let mut seen = Vec::new();
        replay::<Rec, _>(d.path(), "metrics", commit, |r| seen.push(r.v)).unwrap();
        let want: Vec<i64> = (covered as i64..5).collect();
        assert_eq!(seen, want, "commit after {covered} records");
    }
}

#[test]
fn wal_range_footer_value_round_trips() {
    assert_eq!(decode_wal_range(&encode_wal_range((5, 90))), Some((5, 90)));
    assert_eq!(decode_wal_range("7-7"), Some((7, 7)));
    assert_eq!(decode_wal_range("9-3"), None);
    assert_eq!(decode_wal_range("nope"), None);
    assert_eq!(decode_wal_range("1-"), None);
}

/// The walk follows connected blocks and stops at a gap, whatever order the
/// blocks happened to become durable in.
#[test]
fn covered_through_follows_the_chain_and_stops_at_a_gap() {
    let start = WalPosition(10);
    // Nothing on disk: nothing is added.
    assert_eq!(covered_through(start, &[]), start);
    // 10 -> 20 -> 35, listed out of order.
    assert_eq!(
        covered_through(start, &[(20, 35), (10, 20)]),
        WalPosition(35)
    );
    // The block for (20, 35] is missing: a later block (35, 50] that did
    // become durable must NOT carry the walk past the gap.
    assert_eq!(
        covered_through(start, &[(10, 20), (35, 50)]),
        WalPosition(20)
    );
    // Blocks entirely below the commit change nothing.
    assert_eq!(
        covered_through(WalPosition(40), &[(0, 10), (10, 30)]),
        WalPosition(40)
    );
    // A block that straddles the commit extends it.
    assert_eq!(
        covered_through(WalPosition(15), &[(10, 30)]),
        WalPosition(30)
    );
    // A range that starts after the commit and does not connect is ignored.
    assert_eq!(covered_through(start, &[(11, 90)]), start);
}

#[test]
fn commit_removes_fully_covered_segments_but_keeps_the_open_one() {
    let d = tmp();
    let mut w = open(d.path());
    // Force a rollover by committing a position in a later segment.
    let dir = signal_dir(d.path(), "metrics");
    fs::write(dir.join(format!("{:020}.wal", 0)), b"").unwrap();
    fs::write(dir.join(format!("{:020}.wal", 5)), b"").unwrap();
    let later = WalPosition(5 << 32);
    w.commit(later).unwrap();
    assert!(
        !dir.join(format!("{:020}.wal", 0)).exists(),
        "segment 0 is fully covered and should go"
    );
    assert!(
        dir.join(format!("{:020}.wal", 5)).exists(),
        "the segment being written must survive"
    );
}

/// A crash mid-append leaves a torn record. Replay must stop there, hand
/// back the intact prefix, and truncate so the next append is clean.
#[test]
fn torn_tail_is_dropped_and_truncated() {
    let d = tmp();
    let mut w = open(d.path());
    for i in 0..5 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    w.sync().unwrap();
    drop(w);

    // Append garbage, as a crash mid-write would.
    let seg = segment_path(&signal_dir(d.path(), "metrics"), 0).unwrap();
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[9u8; 11]).unwrap();
    drop(f);

    let mut seen = Vec::new();
    let stats =
        replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r)).unwrap();
    assert_eq!(seen.len(), 5, "the intact prefix must survive");
    assert!(stats.truncated_bytes > 0, "the torn tail must be reported");

    // And the next append is readable, because the torn bytes are gone.
    let mut w = open(d.path());
    w.append(&Rec {
        n: "after".into(),
        v: 99,
    })
    .unwrap();
    w.sync().unwrap();
    drop(w);
    let mut seen = Vec::new();
    replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r)).unwrap();
    assert_eq!(seen.len(), 6);
    assert_eq!(seen[5].n, "after");
}

/// A corrupted payload must not be handed to the caller, and must not stop
/// later records from being read.
#[test]
fn bad_crc_fails_replay_and_delivers_nothing_past_it() {
    let d = tmp();
    let mut w = open(d.path());
    for i in 0..4 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    w.sync().unwrap();
    drop(w);

    // Flip a byte inside the second record's payload.
    let seg = segment_path(&signal_dir(d.path(), "metrics"), 0).unwrap();
    let mut bytes = std::fs::read(&seg).unwrap();
    let second = RECORD_HEADER_LEN as usize;
    bytes[second + 2] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();

    // Replay must fail rather than skip one record and continue: recovery must
    // never run past a frame it cannot read.
    let mut seen = Vec::new();
    let err = replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r));
    assert!(err.is_err(), "a bad CRC must fail replay");
    assert!(
        seen.iter().all(|r| r.n == "r0"),
        "only the frame before the corruption may be delivered"
    );
}

#[test]
fn reopening_appends_to_the_existing_segment() {
    let d = tmp();
    let mut w = open(d.path());
    w.append(&Rec {
        n: "first".into(),
        v: 1,
    })
    .unwrap();
    w.sync().unwrap();
    drop(w);

    // A restart must not roll a new segment for every process start.
    let mut w = open(d.path());
    w.append(&Rec {
        n: "second".into(),
        v: 2,
    })
    .unwrap();
    w.sync().unwrap();
    drop(w);

    assert_eq!(
        segments(&signal_dir(d.path(), "metrics")).unwrap().len(),
        1,
        "reopening should reuse the final segment"
    );
    let mut seen = Vec::new();
    replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r)).unwrap();
    assert_eq!(seen.len(), 2, "both records must survive a reopen");
}

#[test]
fn commit_point_survives_and_defaults_to_start() {
    let d = tmp();
    assert_eq!(read_commit(d.path(), "metrics"), WalPosition::START);
    commit_position(d.path(), "metrics", WalPosition(7 << 32)).unwrap();
    assert_eq!(read_commit(d.path(), "metrics"), WalPosition(7 << 32));
}

#[test]
fn writer_stops_accepting_after_a_poisoning_failure() {
    // A writer that failed must not acknowledge further records, or data
    // would be acknowledged without a WAL entry to recover it from.
    let d = tmp();
    let mut w = open(d.path());
    w.poisoned = Some("simulated".into());
    assert!(w
        .append(&Rec {
            n: "x".into(),
            v: 1
        })
        .is_err());
}

#[test]
fn crc_matches_the_ieee_check_value() {
    // The standard CRC-32 check value; also what the original bitwise
    // implementation produced, so records written by older builds verify.
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    assert_eq!(crc32(b""), 0);
}

#[test]
fn crc_detects_a_single_bit_flip() {
    let a = crc32(b"hello");
    assert_eq!(a, crc32(b"hello"));
    assert_ne!(a, crc32(b"hellp"));
}

#[test]
fn discard_covered_removes_whole_segments() {
    let d = tmp();
    let dir = signal_dir(d.path(), "metrics");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(format!("{:020}.wal", 0)), b"").unwrap();
    fs::write(dir.join(format!("{:020}.wal", 1)), b"").unwrap();
    let removed = discard_covered(d.path(), "metrics", WalPosition(2 << 32)).unwrap();
    assert_eq!(removed, 2, "both segments are at or below the cut");
    assert!(segments(&dir).unwrap().is_empty());
}

/// Segment rollover must not lose records: a busy ingest rolls many times
/// and every record must still replay in order.
#[test]
fn rollover_preserves_every_record() {
    let d = tmp();
    let mut w = WalWriter::open_with_segment_limit(
        d.path(),
        "metrics",
        WalSyncMode::Always,
        Duration::from_secs(0),
        512, // force frequent rolls
    )
    .unwrap();
    let written: Vec<Rec> = (0..200)
        .map(|i| Rec {
            n: format!("r{i}"),
            v: i,
        })
        .collect();
    for r in &written {
        w.append(r).unwrap();
    }
    w.sync().unwrap();
    drop(w);

    let segs = segments(&signal_dir(d.path(), "metrics")).unwrap();
    assert!(
        segs.len() > 1,
        "the test must actually have rolled: {segs:?}"
    );
    let mut seen = Vec::new();
    replay::<Rec, _>(d.path(), "metrics", WalPosition::START, |r| seen.push(r)).unwrap();
    assert_eq!(seen.len(), written.len());
    assert_eq!(
        seen, written,
        "records must replay in order across segments"
    );
}

#[test]
fn bounded_cursor_stops_at_the_length_taken_before_recovery_appends() {
    let d = tmp();
    let mut w = open(d.path());
    for i in 0..5 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    let dir = signal_dir(d.path(), "metrics");
    let lens = segment_lengths(&dir).unwrap();
    assert_eq!(lens.len(), 1);
    // Recovery re-appends each replayed record to this same live segment.
    for i in 5..8 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    // A cursor bounded by the length taken before the appends sees only the
    // five records that existed then.
    let (seq, len) = lens[0];
    let (frames, stop) = read_frames(&dir, seq, len).unwrap();
    assert_eq!(frames.len(), 5);
    assert_eq!(stop, FrameStop::Clean);
    let seen: Vec<Rec> = frames
        .iter()
        .map(|f| serde_json::from_slice(&f.payload).unwrap())
        .collect();
    assert_eq!(
        seen.iter().map(|r| r.v).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4]
    );
}

/// Drains a segment through [`FrameCursor`], returning its frames and stop.
fn read_frames(dir: &Path, seq: u64, limit: u64) -> Result<(Vec<WalFrame>, FrameStop)> {
    let mut cursor = FrameCursor::open(dir, seq, limit, WalPosition::START)?;
    let mut frames = Vec::new();
    while let Some(frame) = cursor.next_frame()? {
        frames.push(frame);
    }
    Ok((frames, cursor.stop().unwrap_or(FrameStop::Clean)))
}

/// Writes `n` records and returns the segment dir with its single segment.
fn one_segment(d: &Path, n: i64) -> (PathBuf, u64, u64) {
    let mut w = open(d);
    for i in 0..n {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    w.sync().unwrap();
    drop(w);
    let dir = signal_dir(d, "metrics");
    let (seq, len) = segment_lengths(&dir).unwrap()[0];
    (dir, seq, len)
}

#[test]
fn rollover_chains_coverage_from_the_previous_complete_frame() {
    let d = tmp();
    // A tiny segment limit forces a roll after the first record.
    let mut w = WalWriter::open_with_segment_limit(
        d.path(),
        "metrics",
        WalSyncMode::Always,
        Duration::from_secs(0),
        1,
    )
    .unwrap();
    for i in 0..3 {
        w.append(&Rec {
            n: format!("r{i}"),
            v: i,
        })
        .unwrap();
    }
    w.sync().unwrap();
    drop(w);
    let dir = signal_dir(d.path(), "metrics");
    let lens = segment_lengths(&dir).unwrap();
    assert!(lens.len() >= 2, "the tiny limit must roll: {lens:?}");

    // Walk segments in order, carrying the previous complete frame's end.
    let mut previous = WalPosition::START;
    let mut frames = Vec::new();
    for (seq, len) in &lens {
        let mut cursor = FrameCursor::open(&dir, *seq, *len, previous).unwrap();
        while let Some(frame) = cursor.next_frame().unwrap() {
            frames.push(frame);
        }
        assert_eq!(cursor.stop(), Some(FrameStop::Clean));
        previous = cursor.previous_end();
    }
    assert_eq!(frames.len(), 3);
    // The first frame of the second segment chains from the first segment's
    // last frame, not from the second segment's origin.
    assert_eq!(frames[1].start, frames[0].end);
    assert_eq!(frames[2].start, frames[1].end);
}

#[test]
fn missing_inventoried_segment_is_an_error_not_clean() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 2);
    let path = segment_path(&dir, seq).unwrap();
    fs::remove_file(&path).unwrap();
    let err = FrameCursor::open(&dir, seq, len, WalPosition::START);
    assert!(
        err.is_err(),
        "a named segment that vanished must not read as empty"
    );
}

/// Opening the writer over a torn tail must trim exactly where the reader says
/// valid frames end. A disagreement would let the writer append after bytes
/// replay cannot parse, or drop a frame replay could have recovered.
#[test]
fn writer_open_trims_a_torn_tail_where_the_reader_stops() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 3);
    let path = segment_path(&dir, seq).unwrap();
    let (clean, _) = read_frames(&dir, seq, len).unwrap();
    let last_valid = clean.last().unwrap().end.byte_offset();
    // Append a partial header, as a crash mid-append leaves.
    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(&[9, 9, 9]);
    fs::write(&path, &bytes).unwrap();

    // Reopening the writer trims the tail.
    let w = open(d.path());
    drop(w);
    assert_eq!(fs::metadata(&path).unwrap().len(), last_valid);
    // The reader now sees the same frames and a clean end.
    let (after, stop) = read_frames(&dir, seq, last_valid).unwrap();
    assert_eq!(after.len(), 3);
    assert_eq!(stop, FrameStop::Clean);
}

/// A complete frame with a bad CRC is corruption, not a torn tail. The writer
/// must refuse to open rather than append after it.
#[test]
fn writer_open_refuses_to_append_after_a_bad_crc_frame() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 3);
    let path = segment_path(&dir, seq).unwrap();
    let (frames, _) = read_frames(&dir, seq, len).unwrap();
    let second = frames[1].start.byte_offset();
    let mut bytes = fs::read(&path).unwrap();
    bytes[(second + 8) as usize] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let err = WalWriter::open(d.path(), "metrics", WalSyncMode::Always, Duration::ZERO)
        .expect_err("the writer must not open after a corrupt frame");
    let message = err.to_string();
    // The error names the segment and the exact stop, so an operator can find
    // the frame. Exact text, not a substring: an unrelated failure must not pass.
    assert_eq!(
        message,
        format!(
            "Internal error: WAL segment {seq} is corrupt (BadCrc {{ offset: {second} }}); refusing to append after it"
        ),
        "the open must fail with the segment and the exact corrupt frame offset"
    );
    assert_eq!(
        fs::read(&path).unwrap(),
        bytes,
        "the corrupt bytes must stay on disk for the operator"
    );
}

#[test]
fn stop_policy_trims_only_a_torn_tail_in_the_newest_segment() {
    let torn = FrameStop::TornTail { offset: 40 };
    assert_eq!(stop_action(torn, true), StopAction::TrimTo(40));
    // An older segment cannot be torn by a crash, so it halts instead.
    assert_eq!(stop_action(torn, false), StopAction::Halt);
    assert_eq!(stop_action(FrameStop::Clean, true), StopAction::Continue);
    assert_eq!(stop_action(FrameStop::Clean, false), StopAction::Continue);
}

#[test]
fn corruption_halts_even_in_the_newest_segment() {
    let bad = FrameStop::BadCrc { offset: 8 };
    assert_eq!(stop_action(bad, true), StopAction::Halt);
    let overflow = FrameStop::BadLength { offset: 8 };
    assert_eq!(stop_action(overflow, true), StopAction::Halt);
}

#[test]
fn frames_keep_their_original_coverage_positions() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 3);
    let (frames, stop) = read_frames(&dir, seq, len).unwrap();
    assert_eq!(stop, FrameStop::Clean);
    assert_eq!(frames.len(), 3);
    // The first frame starts at the segment origin, and each frame starts
    // where the previous one ended: that chain is the exact coverage.
    assert_eq!(frames[0].start.byte_offset(), 0);
    for pair in frames.windows(2) {
        assert_eq!(pair[1].start, pair[0].end);
    }
    assert_eq!(frames.last().unwrap().end.byte_offset(), len);
}

#[test]
fn torn_final_frame_stops_as_torn_tail_without_truncating() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 3);
    let path = segment_path(&dir, seq).unwrap();
    // Cut the last record in half, as a crash mid-append leaves it.
    let cut = len - 5;
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(cut)
        .unwrap();
    let (frames, stop) = read_frames(&dir, seq, cut).unwrap();
    assert_eq!(frames.len(), 2, "the two complete frames stay readable");
    assert!(matches!(stop, FrameStop::TornTail { .. }));
    // The reader must not trim: trimming is a caller decision.
    assert_eq!(fs::metadata(&path).unwrap().len(), cut);
}

#[test]
fn torn_header_is_a_torn_tail() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 1);
    let path = segment_path(&dir, seq).unwrap();
    // Leave only three bytes of the length field of a would-be next frame.
    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(&[1, 2, 3]);
    fs::write(&path, &bytes).unwrap();
    let (frames, stop) = read_frames(&dir, seq, bytes.len() as u64).unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(stop, FrameStop::TornTail { offset: len });
}

#[test]
fn complete_bad_crc_is_corruption_not_a_torn_tail() {
    let d = tmp();
    let (dir, seq, len) = one_segment(d.path(), 3);
    let path = segment_path(&dir, seq).unwrap();
    let (first, _) = read_frames(&dir, seq, len).unwrap();
    let second_frame = first[1].start.byte_offset();
    // Flip a byte inside the second frame's payload; the frame is complete.
    let mut bytes = fs::read(&path).unwrap();
    bytes[(second_frame + 8) as usize] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let (frames, stop) = read_frames(&dir, seq, len).unwrap();
    assert_eq!(
        frames.len(),
        1,
        "frames before the corruption stay readable"
    );
    assert_eq!(
        stop,
        FrameStop::BadCrc {
            offset: second_frame
        }
    );
    // The bad frame must stay on disk untouched for the operator.
    assert_eq!(fs::metadata(&path).unwrap().len(), len);
}
