//! The micro-batch committer against a model of a server that replays from a position.
use super::{ModelFeed, ScriptLink, control, ends, limits, session};
use crate::execution::ExecutionError;
use crate::streaming::{
    Batch, BatchEnd, BatchPublisher, Committer, Control, DriveError, FeedError, PublishFailed,
};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

fn positions(batches: &[Batch]) -> Vec<Option<String>> {
    batches.iter().map(|batch| batch.position.clone()).collect()
}

#[derive(Default)]
struct Recorder {
    published: Vec<Batch>,
    /// Fail the publication of the batch with this index (counting every attempt).
    fail_at: Option<usize>,
    attempts: usize,
}

impl BatchPublisher for Recorder {
    fn publish(&mut self, batch: &Batch) -> Result<(), PublishFailed> {
        self.attempts += 1;
        if self.fail_at == Some(self.attempts - 1) {
            return Err(PublishFailed);
        }
        self.published.push(batch.clone());
        Ok(())
    }
}

#[test]
fn a_record_count_cuts_batches_and_the_cursor_follows_each_confirmed_one() {
    let feed = ModelFeed::with(5);
    let mut committer = Committer::new(feed.clone(), limits(2, 150), session(30_000));
    let mut link = ScriptLink::default();
    let mut batches = Vec::new();
    for _ in 0..3 {
        let batch = committer.next_batch(&mut link, &control()).unwrap();
        // Nothing is committed until the host confirms.
        let before = committer.committed().map(str::to_owned);
        committer.confirm(&batch).unwrap();
        assert_ne!(before.as_deref(), committer.committed());
        batches.push(batch);
    }
    assert_eq!(
        positions(&batches),
        [Some("2".into()), Some("4".into()), Some("5".into())]
    );
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.records.len())
            .collect::<Vec<_>>(),
        [2, 2, 1],
        "the last batch ends at the window, with what arrived"
    );
    assert_eq!(ends(&batches[..2]), [BatchEnd::Records, BatchEnd::Records]);
    assert_eq!(feed.0.lock().unwrap().acknowledged.len(), 3);
}

#[test]
fn the_window_starts_at_the_first_record_and_cuts_a_batch_while_events_arrive_over_time() {
    let feed = ModelFeed::with(0);
    let mut committer = Committer::new(feed.clone(), limits(1_000, 120), session(30_000));
    let mut link = ScriptLink::default();
    let producer = {
        let feed = feed.clone();
        std::thread::spawn(move || {
            for _ in 0..4 {
                std::thread::sleep(Duration::from_millis(80));
                feed.release(1);
            }
        })
    };
    let mut batches = Vec::new();
    let mut records = 0;
    while records < 4 {
        let batch = committer.next_batch(&mut link, &control()).unwrap();
        assert!(
            !batch.records.is_empty(),
            "a quiet stream makes no empty batch"
        );
        records += batch.records.len();
        committer.confirm(&batch).unwrap();
        batches.push(batch);
    }
    producer.join().unwrap();
    assert!(
        batches.len() >= 2,
        "events spread over time make several batches"
    );
    assert!(batches.iter().all(|batch| batch.end == BatchEnd::Window));
    assert_eq!(committer.committed(), Some("4"));
}

#[test]
fn a_failed_publication_does_not_advance_the_cursor_and_the_batch_is_delivered_again() {
    let feed = ModelFeed::with(4);
    let mut committer = Committer::new(feed.clone(), limits(2, 10_000), session(30_000));
    let mut link = ScriptLink::default();
    let first = committer.next_batch(&mut link, &control()).unwrap();
    committer.confirm(&first).unwrap();
    assert_eq!(committer.committed(), Some("2"));

    let second = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(second.position.as_deref(), Some("4"));
    // The destination fails: the committed position stays at 2.
    committer.abandon();
    assert_eq!(committer.committed(), Some("2"));

    let again = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(again.records, second.records, "the same records come back");
    assert_eq!(
        feed.0.lock().unwrap().connects,
        [None, Some("2".to_owned())]
    );
    assert_eq!(feed.0.lock().unwrap().abandons, 1);
}

#[test]
fn a_dropped_connection_ends_the_batch_and_the_next_one_resumes_without_losing_the_tail() {
    let feed = ModelFeed::with(6);
    feed.0.lock().unwrap().drop_after = Some(3);
    let mut committer = Committer::new(feed.clone(), limits(100, 10_000), session(30_000));
    let mut link = ScriptLink::default();

    let first = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(first.end, BatchEnd::Disconnected);
    assert_eq!(
        first.records.len(),
        3,
        "everything read before the drop is kept"
    );
    committer.confirm(&first).unwrap();

    // Reconnecting waits and then asks from the committed position.
    feed.0.lock().unwrap().end_after = Some(6);
    let second = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(
        feed.0.lock().unwrap().connects,
        [None, Some("3".to_owned())]
    );
    assert_eq!(second.end, BatchEnd::StreamEnded);
    let numbers: Vec<i64> = first
        .records
        .iter()
        .chain(&second.records)
        .map(|record| record["n"].as_i64().unwrap())
        .collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5, 6]);
}

#[test]
fn an_unconfirmed_batch_at_a_drop_is_read_again_from_the_committed_position() {
    let feed = ModelFeed::with(6);
    feed.0.lock().unwrap().drop_after = Some(3);
    let mut committer = Committer::new(feed.clone(), limits(100, 10_000), session(30_000));
    let mut link = ScriptLink::default();
    let first = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(first.end, BatchEnd::Disconnected);
    // The destination fails; the three records are not committed.
    committer.abandon();
    assert_eq!(committer.committed(), None);
    feed.0.lock().unwrap().end_after = Some(6);
    let again = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(again.records.len(), 6, "the uncommitted tail is read again");
    assert_eq!(feed.0.lock().unwrap().connects, [None, None]);
}

#[test]
fn reconnecting_backs_off_and_gives_up_after_the_attempts() {
    let feed = ModelFeed::with(1);
    feed.0.lock().unwrap().refuse_connects = 100;
    let mut committer = Committer::new(feed.clone(), limits(10, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let started = std::time::Instant::now();
    let error = committer.next_batch(&mut link, &control()).unwrap_err();
    assert_eq!(
        error,
        FeedError::Host(ExecutionError::StreamReconnectsExhausted)
    );
    // 5 ms, then 10 ms, then 20 ms: three waits before the fourth failure ends it.
    assert!(started.elapsed() >= Duration::from_millis(30));
}

#[test]
fn the_maximum_duration_ends_the_session_and_returns_the_open_batch() {
    let feed = ModelFeed::with(3);
    let mut committer = Committer::new(feed.clone(), limits(100, 60_000), session(150));
    let mut link = ScriptLink::default();
    let batch = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(batch.end, BatchEnd::MaxDuration);
    assert_eq!(batch.records.len(), 3);
    assert!(committer.is_over());
    committer.confirm(&batch).unwrap();
    let after = committer.next_batch(&mut link, &control()).unwrap();
    assert!(after.records.is_empty());
    assert_eq!(after.end, BatchEnd::MaxDuration);
}

#[test]
fn cancellation_ends_the_session_and_drive_discards_the_open_batch() {
    let feed = ModelFeed::with(3);
    let mut committer = Committer::new(feed.clone(), limits(100, 60_000), session(30_000));
    let mut link = ScriptLink::default();
    let cancelled = AtomicBool::new(false);
    let flag = || cancelled.load(Ordering::SeqCst);
    let mut recorder = Recorder::default();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            cancelled.store(true, Ordering::SeqCst);
        });
        let report = committer
            .drive(&mut link, &mut recorder, &Control::new(&flag))
            .unwrap();
        assert_eq!(report.end, BatchEnd::Cancelled);
    });
    assert!(
        recorder.published.is_empty(),
        "the open batch was discarded"
    );
    assert_eq!(committer.committed(), None);
    assert_eq!(feed.0.lock().unwrap().abandons, 1);
}

#[test]
fn drive_publishes_every_batch_and_commits_the_last_one_at_the_end_of_the_stream() {
    let feed = ModelFeed::with(5);
    feed.0.lock().unwrap().end_after = Some(5);
    let mut committer = Committer::new(feed.clone(), limits(2, 10_000), session(30_000));
    let mut recorder = Recorder::default();
    let report = committer
        .drive(&mut ScriptLink::default(), &mut recorder, &control())
        .unwrap();
    assert_eq!(
        (report.batches, report.records, report.end),
        (3, 5, BatchEnd::StreamEnded)
    );
    assert_eq!(
        positions(&recorder.published),
        [Some("2".into()), Some("4".into()), Some("5".into())]
    );
    assert_eq!(committer.committed(), Some("5"));
}

#[test]
fn drive_stops_at_a_failed_publication_and_the_next_session_starts_from_the_committed_position() {
    let feed = ModelFeed::with(6);
    let mut committer = Committer::new(feed.clone(), limits(2, 10_000), session(30_000));
    let mut recorder = Recorder {
        fail_at: Some(1),
        ..Recorder::default()
    };
    let error = committer
        .drive(&mut ScriptLink::default(), &mut recorder, &control())
        .unwrap_err();
    assert_eq!(error, DriveError::Publish(PublishFailed));
    assert_eq!(positions(&recorder.published), [Some("2".into())]);
    assert_eq!(committer.committed(), Some("2"));

    // A new session (a restart) reads from the position the destination holds.
    let feed = ModelFeed::with(6);
    feed.0.lock().unwrap().end_after = Some(6);
    let mut next = Committer::new(feed.clone(), limits(2, 10_000), session(30_000));
    next.resume_from(Some("2".into()));
    let mut recorder = Recorder::default();
    next.drive(&mut ScriptLink::default(), &mut recorder, &control())
        .unwrap();
    assert_eq!(feed.0.lock().unwrap().connects, [Some("2".to_owned())]);
    assert_eq!(recorder.published[0].records[0]["n"], 3);
}

#[test]
fn a_batch_the_host_never_settled_is_settled_by_the_committed_position_it_reads_next() {
    let feed = ModelFeed::with(4);
    let mut committer = Committer::new(feed.clone(), limits(2, 10_000), session(30_000));
    let mut link = ScriptLink::default();
    let published = committer.next_batch(&mut link, &control()).unwrap();
    // The host's control store says the batch committed: it is acknowledged, not abandoned.
    committer.resume_from(published.position.clone());
    assert_eq!(feed.0.lock().unwrap().acknowledged.len(), 1);
    assert_eq!(feed.0.lock().unwrap().abandons, 0);

    let lost = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(lost.position.as_deref(), Some("4"));
    // The control store still says 2: the batch is abandoned and read again.
    committer.resume_from(Some("2".into()));
    assert_eq!(feed.0.lock().unwrap().abandons, 1);
    let again = committer.next_batch(&mut link, &control()).unwrap();
    assert_eq!(again.records, lost.records);
}

#[test]
fn the_host_deadline_returns_an_empty_batch_and_leaves_the_session_open() {
    let feed = ModelFeed::with(0);
    let mut committer = Committer::new(feed, limits(10, 1_000), session(30_000));
    let mut link = ScriptLink::default();
    let batch = committer
        .next_batch(
            &mut link,
            &Control::new(&super::NEVER)
                .until(std::time::Instant::now() + Duration::from_millis(60)),
        )
        .unwrap();
    assert!(batch.records.is_empty());
    assert_eq!(batch.end, BatchEnd::HostDeadline);
    assert!(!committer.is_over());
}

#[test]
fn a_byte_bound_cuts_a_batch_even_below_the_record_count() {
    let feed = ModelFeed::with(10);
    let mut tight = limits(100, 10_000);
    tight.max_bytes = 25; // events weigh 10 bytes each in the model
    let mut committer = Committer::new(feed, tight, session(30_000));
    let batch = committer
        .next_batch(&mut ScriptLink::default(), &control())
        .unwrap();
    assert_eq!(batch.end, BatchEnd::Bytes);
    assert_eq!(batch.records.len(), 3);
}

#[test]
fn confirm_pending_acknowledges_a_committed_batch_without_dropping_when_it_has_no_position() {
    struct PositionlessFeed {
        delivered: bool,
        acknowledged: usize,
        abandoned: usize,
    }
    impl crate::streaming::RecordFeed for PositionlessFeed {
        fn connect(
            &mut self,
            _: Option<&str>,
            _: &mut dyn crate::streaming::FeedLink,
        ) -> Result<(), FeedError> {
            Ok(())
        }
        fn poll(&mut self, _: Duration) -> Result<crate::streaming::FeedPoll, FeedError> {
            if self.delivered {
                return Ok(crate::streaming::FeedPoll::Idle);
            }
            self.delivered = true;
            Ok(crate::streaming::FeedPoll::Item(
                crate::streaming::FeedItem {
                    records: vec![serde_json::json!({"n": 1})],
                    position: None,
                    bytes: 10,
                },
            ))
        }
        fn acknowledge(&mut self, _: &crate::streaming::BatchReceipt) -> Result<(), FeedError> {
            self.acknowledged += 1;
            Ok(())
        }
        fn abandon(&mut self) {
            self.abandoned += 1;
        }
        fn close(&mut self) {}
    }
    let feed = PositionlessFeed {
        delivered: false,
        acknowledged: 0,
        abandoned: 0,
    };
    let mut committer = Committer::new(feed, limits(1, 10_000), session(30_000));
    let batch = committer
        .next_batch(&mut ScriptLink::default(), &control())
        .unwrap();
    assert_eq!(batch.position, None);
    committer.confirm_pending(None);
    assert_eq!(committer.committed(), None);
    // A second batch runs without abandoning the first.
    let again = committer
        .next_batch(
            &mut ScriptLink::default(),
            &Control::new(&super::NEVER)
                .until(std::time::Instant::now() + Duration::from_millis(20)),
        )
        .unwrap();
    assert!(again.records.is_empty());
}
