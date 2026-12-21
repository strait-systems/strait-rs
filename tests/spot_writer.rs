use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    time::{Duration, Instant},
};
use strait::{
    book::l2::{Book, BookError},
    connector::{
        binance::spot::{
            sbe::{DecodeError, DecodeLimits},
            sync::{SequenceState, SyncError},
            writer::{
                Config, Outcome, RecoveryLimits, Seed, SnapshotPort, Writer, WriterError,
                WriterObserver, WriterPhase, WriterThread,
            },
        },
        session::{
            Failure, Generation, Payload, QueueLimits, SessionInput, execution::Placement, queue,
        },
    },
    market_data::{Level, Price, Quantity, Scale, Scales},
};

const DEPTH: &[u8] = include_bytes!("fixtures/binance/spot/depth.bin");
const SNAPSHOT: &[u8] = include_bytes!("fixtures/binance/spot/snapshot.bin");
fn config() -> Config {
    Config {
        symbol: "BTCUSDT".into(),
        generation: Generation::new(NonZeroU64::new(1).unwrap()),
        sync_cycle: strait::connector::binance::spot::sync::SyncCycle::new(
            std::num::NonZeroU64::new(1).unwrap(),
        ),
        scales: Scales {
            price: Scale::new(2).unwrap(),
            quantity: Scale::new(3).unwrap(),
        },
        decode: DecodeLimits {
            max_message_bytes: 4096,
            max_levels_per_message: 16,
            max_symbol_bytes: 32,
            max_rate_limits: 8,
        },
        max_book_levels_per_side: 16,
        max_seed_retained_bytes: 4096,
        max_update_age: Duration::from_secs(1),
        freshness: strait::connector::binance::spot::writer::FreshnessLimits {
            backlog_age: Duration::from_millis(100),
            inactivity: Duration::from_secs(2),
            observation_timeout: Duration::from_millis(100),
            catch_up_timeout: Duration::from_secs(2),
            inactivity_timeout: Duration::from_secs(30),
            check_interval: Duration::from_millis(1),
        },
    }
}
fn seed() -> Seed {
    Seed {
        token: config().token(),
        request_id: "snap1".into(),
        payload: Payload::from_static(SNAPSHOT),
    }
}
fn input(bytes: Vec<u8>) -> SessionInput {
    SessionInput {
        generation: config().generation,
        received_at: Instant::now(),
        payload: bytes.into(),
    }
}

#[test]
fn fixture_replay_commits_only_validated_book_actions() {
    let mut writer = Writer::new(config()).unwrap();
    writer.seed(&seed()).unwrap();
    assert_eq!(
        writer
            .diagnostic_book()
            .bids()
            .iter()
            .map(|l| (l.price.units(), l.quantity.units()))
            .collect::<Vec<_>>(),
        vec![(6499900, 2500), (6500000, 1500)]
    );
    assert_eq!(
        writer.state(),
        SequenceState::Bridging {
            last_update_id: 100
        }
    );
    let first = input(DEPTH.to_vec());
    assert_eq!(
        writer.depth(&first, Instant::now()).unwrap(),
        Outcome::Applied
    );
    assert_eq!(
        writer.state(),
        SequenceState::Following {
            last_update_id: 103
        }
    );
    let book = writer.diagnostic_book();
    assert_eq!(book.bids().len(), 1);
    assert_eq!(book.best_bid().unwrap().price.units(), 6500000);
    assert_eq!(book.best_bid().unwrap().quantity.units(), 1250);
    assert_eq!(book.best_ask().unwrap().price.units(), 6500100);
    assert_eq!(
        writer.depth(&first, Instant::now()).unwrap(),
        Outcome::Duplicate
    );
    let mut stale = input(vec![0]);
    stale.generation = config().generation.successor().unwrap();
    assert_eq!(
        writer.depth(&stale, Instant::now()).unwrap(),
        Outcome::Stale
    );
    let mut old_seed = seed();
    old_seed.token.sync_cycle = old_seed.token.sync_cycle.successor().unwrap();
    assert_eq!(writer.seed(&old_seed).unwrap(), Outcome::Stale);
    let before = writer.diagnostic_book().bids().to_vec();
    let mut gap = DEPTH.to_vec();
    // Stream root eventTime at 8, first update at 16, last at 24 (schema 1:0).
    gap[16..24].copy_from_slice(&105_i64.to_le_bytes());
    gap[24..32].copy_from_slice(&106_i64.to_le_bytes());
    assert!(matches!(
        writer.depth(&input(gap), Instant::now()),
        Err(WriterError::Sync(SyncError::Gap))
    ));
    assert_eq!(writer.state(), SequenceState::Invalid);
    assert_eq!(writer.diagnostic_book().bids(), before);
}

#[test]
fn malformed_age_and_oversized_book_fail_without_false_commit() {
    let mut oversized = config();
    oversized.symbol = "X"
        .repeat(oversized.decode.max_symbol_bytes + 1)
        .into_boxed_str();
    assert!(matches!(
        Writer::new(oversized),
        Err(WriterError::Configuration)
    ));
    for age in [false, true] {
        let mut writer = Writer::new(config()).unwrap();
        writer.seed(&seed()).unwrap();
        let value = input(if age { DEPTH.to_vec() } else { vec![0] });
        let now = if age {
            value.received_at + Duration::from_secs(2)
        } else {
            Instant::now()
        };
        assert!(writer.depth(&value, now).is_err());
        assert_eq!(writer.state(), SequenceState::Invalid);
        assert_eq!(writer.diagnostic_book().bids().len(), 2);
    }
    let mut c = config();
    c.max_book_levels_per_side = 1;
    let mut writer = Writer::new(c).unwrap();
    assert_eq!(
        writer.seed(&seed()).unwrap_err(),
        WriterError::Book(BookError::Capacity)
    );
    assert!(writer.diagnostic_book().bids().is_empty());
}

fn level(p: u64, q: u64) -> Level {
    Level {
        price: Price::from_sbe(p as i64, 0, Scale::new(0).unwrap()).unwrap(),
        quantity: Quantity::from_sbe(q as i64, 0, Scale::new(0).unwrap()).unwrap(),
    }
}
#[test]
fn decoder_rejects_combined_depth_before_book_application() {
    let mut config = config();
    // Each side has 64 entries and fits the book independently.
    config.max_book_levels_per_side = 128;
    config.decode.max_levels_per_message = 127;
    let mut writer = Writer::new(config).unwrap();
    writer.seed(&seed()).unwrap();
    let event = input(include_bytes!("fixtures/binance/spot/depth-128.bin").to_vec());
    assert_eq!(
        writer.depth(&event, event.received_at),
        Err(WriterError::Decode(DecodeError::LimitExceeded))
    );
    assert_eq!(writer.state(), SequenceState::Invalid);
    assert_eq!(writer.diagnostic_book().bids().len(), 2);
    assert_eq!(writer.diagnostic_book().asks().len(), 1);
}

#[test]
fn invalid_increment_prices_invalidate_the_writer_without_mutation() {
    // Stream 1:0 has a 34-byte header/root, a 4-byte group header and 16-byte levels.
    for second_bid in [6_500_000_i64, 6_500_001] {
        let mut writer = Writer::new(config()).unwrap();
        writer.seed(&seed()).unwrap();
        let bids = writer.diagnostic_book().bids().to_vec();
        let asks = writer.diagnostic_book().asks().to_vec();
        let mut depth = DEPTH.to_vec();
        depth[54..62].copy_from_slice(&second_bid.to_le_bytes());
        let event = input(depth);
        assert_eq!(
            writer.depth(&event, event.received_at),
            Err(WriterError::Book(BookError::UpdateOrder))
        );
        assert_eq!(writer.state(), SequenceState::Invalid);
        assert_eq!(writer.diagnostic_book().bids(), bids);
        assert_eq!(writer.diagnostic_book().asks(), asks);
    }
}

#[test]
fn strict_increment_order_is_checked_before_either_side_changes() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 8).unwrap();
    let bids = [level(2, 1), level(1, 1)];
    let asks = [level(3, 1), level(4, 1)];
    book.update(scales, &bids, &asks).unwrap();
    book.update(scales, &[], &[]).unwrap();
    for invalid in [
        vec![level(3, 0), level(3, 2)],
        vec![level(4, 2), level(3, 0)],
        vec![level(3, 2), level(4, 2), level(3, 0)],
    ] {
        assert_eq!(
            book.update(scales, &[level(2, 0)], &invalid),
            Err(BookError::UpdateOrder)
        );
        assert_eq!(book.bids(), &[bids[1], bids[0]]);
        assert_eq!(book.asks(), asks);
    }
}

#[test]
fn snapshot_checks_both_sides_before_replacing_in_storage_order() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 3).unwrap();
    let bids = [level(3, 2), level(2, 0), level(1, 1)];
    let asks = [level(4, 1), level(5, 0), level(6, 2)];
    book.replace(scales, &bids, &asks).unwrap();
    assert_eq!(book.bids(), &[bids[2], bids[0]]);
    assert_eq!(book.asks(), &[asks[0], asks[2]]);

    for (bad_bids, bad_asks, error) in [
        (
            [level(1, 1), level(2, 1)],
            [asks[0], asks[2]],
            BookError::SnapshotOrder,
        ),
        (
            [level(3, 9), bids[2]],
            [asks[2], asks[0]],
            BookError::SnapshotOrder,
        ),
        (
            [level(3, 9), bids[2]],
            [asks[0], level(4, 0)],
            BookError::Duplicate,
        ),
    ] {
        assert_eq!(book.replace(scales, &bad_bids, &bad_asks), Err(error));
        assert_eq!(book.bids(), &[bids[2], bids[0]]);
        assert_eq!(book.asks(), &[asks[0], asks[2]]);
    }
    book.replace(scales, &[], &[level(7, 1)]).unwrap();
    assert!(book.bids().is_empty());
    assert_eq!(book.asks(), &[level(7, 1)]);
}

#[test]
fn bounded_book_matches_independent_btree_after_each_generated_action() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 64).unwrap();
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();
    let mut rng = 0x535452414954_u64;
    for _ in 0..2000 {
        let mut batch = [BTreeMap::new(), BTreeMap::new()];
        for _ in 0..12 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1); // Retained deterministic test RNG, not domain arithmetic.
            let side = (rng >> 32) as usize % 2;
            let p = 1 + (rng >> 16) % 64;
            let q = (rng >> 8) % 5;
            batch[side].insert(p, level(p, q));
        }
        // Generate valid wire order independently of the book's storage order.
        let [bid_batch, ask_batch] = batch;
        let update = [
            bid_batch.into_values().rev().collect::<Vec<_>>(),
            ask_batch.into_values().collect::<Vec<_>>(),
        ];
        for (changes, reference) in update.iter().zip([&mut bids, &mut asks]) {
            for l in changes {
                if l.quantity.units() == 0 {
                    reference.remove(&l.price.units());
                } else {
                    reference.insert(l.price.units(), l.quantity.units());
                }
            }
        }
        book.update(scales, &update[0], &update[1]).unwrap();
        for (actual, reference) in [(book.bids(), &bids), (book.asks(), &asks)] {
            assert_eq!(
                actual
                    .iter()
                    .map(|l| (l.price.units(), l.quantity.units()))
                    .collect::<Vec<_>>(),
                reference.iter().map(|(p, q)| (*p, *q)).collect::<Vec<_>>()
            );
        }
        assert_eq!(
            book.best_bid().map(|l| l.price.units()),
            bids.last_key_value().map(|(p, _)| *p)
        );
        assert_eq!(
            book.best_ask().map(|l| l.price.units()),
            asks.first_key_value().map(|(p, _)| *p)
        );
    }
    let mut small = Book::new(scales, 1).unwrap();
    let original = book.bids().to_vec();
    assert_eq!(
        book.replace(scales, &[level(2, 1), level(2, 2)], &[]),
        Err(BookError::Duplicate)
    );
    assert_eq!(book.bids(), original);
    small
        .replace(scales, &[level(1, 1)], &[level(4, 1)])
        .unwrap();
    assert_eq!(
        small.update(scales, &[level(1, 2)], &[level(5, 1)]),
        Err(BookError::Capacity)
    );
    assert_eq!(small.best_bid().unwrap().quantity.units(), 1); // Ask failure cannot partially change bids.
    small
        .update(scales, &[level(2, 2), level(1, 0)], &[])
        .unwrap(); // Delete first, no temporary overflow.
    assert_eq!(small.best_bid().unwrap().price.units(), 2);
    assert_eq!(
        small.replace(scales, &[level(2, 1), level(2, 2)], &[]),
        Err(BookError::Capacity)
    );
}

// Inject a correlated fixture response without starting a snapshot network session.
fn start_with_snapshot(
    config: Config,
    input: strait::connector::session::InputReceiver,
) -> (WriterThread, WriterObserver, SnapshotPort) {
    let limits = RecoveryLimits {
        messages: 8,
        retained_bytes: 32768,
        max_attempts: 3,
        retry_interval: Duration::from_millis(1),
        timeout: Duration::from_secs(5),
        replay_per_turn: 1,
    };
    let (thread, observer, mut port) =
        WriterThread::start(config, limits, input, Placement::Unpinned).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let ticket = loop {
        if let Some(ticket) = port.request() {
            break ticket;
        }
        assert!(observer.current().failure.is_none());
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    };
    port.reply(ticket, snapshot_at(101)).unwrap();
    (thread, observer, port)
}

#[test]
fn idle_source_failure_fences_writer_and_retains_join_handle_on_timeout() {
    let (mut tx, rx, monitor) = queue(
        config().generation,
        QueueLimits {
            messages: 8,
            retained_bytes: 4096,
            message_bytes: 4096,
        },
    )
    .unwrap();
    let (mut thread, observer, _port) = start_with_snapshot(config(), rx);
    tx.try_push(input(DEPTH.to_vec())).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while observer.current().phase != WriterPhase::Following {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert!(thread.join(Duration::ZERO).is_err());
    monitor.retire_with(Failure::Deadline);
    assert!(observer.current().failure.is_some());
    let report = thread.join(Duration::from_secs(2)).unwrap();
    assert_eq!(report.received, 1);
    assert_eq!(report.recovery.writer().state(), SequenceState::Invalid);
    assert_eq!(
        report.recovery.writer().failure(),
        Some(WriterError::Source(Failure::Deadline))
    );
    assert_eq!(
        observer.current().failure,
        Some(WriterError::Source(Failure::Deadline))
    );
}

#[test]
fn directly_seeded_writer_rejects_insufficient_alignment() {
    let mut writer = Writer::new(config()).unwrap();
    writer.seed(&seed()).unwrap();
    let value = ranged(105, 106, Instant::now());
    assert_eq!(
        writer.depth(&value, Instant::now()),
        Err(WriterError::Sync(SyncError::Gap))
    );
    assert_eq!(writer.state(), SequenceState::Invalid);
}

#[tokio::test]
async fn local_websocket_drives_book_then_gap_or_disconnect_invalidates() {
    use futures_util::SinkExt;
    use strait::connector::session::transport::{
        ApplicationKind, Config as TransportConfig, Session,
    };
    use tokio_tungstenite::{
        accept_async,
        tungstenite::{Message, client::IntoClientRequest},
    };
    for gap in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = TransportConfig {
            queue: QueueLimits {
                messages: 16,
                retained_bytes: 65536,
                message_bytes: 4096,
            },
            read_buffer_bytes: 4096,
            max_frame_bytes: 4096,
            max_message_bytes: 4096,
            max_write_bytes: 4096,
            dial_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(2),
            control_timeout: Duration::from_secs(1),
            close_timeout: Duration::from_millis(50),
            check_interval: Duration::from_millis(1),
            max_queue_age: Duration::from_secs(1),
            messages_per_turn: std::num::NonZeroUsize::new(32).unwrap(),
            max_turn_time: Duration::from_micros(50),
            application: ApplicationKind::Binary,
        };
        let (session, out) = Session::new(
            format!("ws://127.0.0.1:{}/", listener.local_addr().unwrap().port())
                .into_client_request()
                .unwrap(),
            config().generation,
            cfg,
        )
        .unwrap();
        let (_stop, cancel) = tokio::sync::watch::channel(false);
        let client = tokio::spawn(session.run(cancel));
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        // Snapshot result is supplied after stream establishment; the fixture is a seed,
        // not a snapshot request implementation.
        let (mut writer, observer, _port) = start_with_snapshot(config(), out.input);
        socket.send(Message::Binary(DEPTH.into())).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while observer.current().phase != WriterPhase::Following {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if gap {
            socket.send(Message::Binary(DEPTH.into())).await.unwrap(); // Duplicate never mutates.
            let mut bytes = DEPTH.to_vec();
            bytes[16..24].copy_from_slice(&105_i64.to_le_bytes());
            bytes[24..32].copy_from_slice(&106_i64.to_le_bytes());
            socket.send(Message::Binary(bytes.into())).await.unwrap();
        } else {
            drop(socket);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while observer.current().failure.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let report = writer.join(Duration::from_secs(2)).unwrap();
        assert_eq!(report.received, if gap { 3 } else { 1 });
        assert_eq!(report.recovery.writer().state(), SequenceState::Invalid);
        assert_eq!(
            report
                .recovery
                .writer()
                .diagnostic_book()
                .best_bid()
                .unwrap()
                .quantity
                .units(),
            1250
        );
        if gap {
            assert!(matches!(
                report.recovery.writer().failure(),
                Some(WriterError::Sync(SyncError::Gap))
            ));
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), client)
            .await
            .unwrap()
            .unwrap();
    }
}

fn recovery(now: Instant, messages: usize) -> strait::connector::binance::spot::writer::Recovery {
    use strait::connector::binance::spot::writer::{Recovery, RecoveryLimits};
    Recovery::new(
        config(),
        RecoveryLimits {
            messages,
            retained_bytes: 8192,
            max_attempts: 3,
            retry_interval: Duration::from_millis(1),
            timeout: Duration::from_secs(1),
            replay_per_turn: 1,
        },
        now,
    )
    .unwrap()
}
fn ranged(first: i64, last: i64, now: Instant) -> SessionInput {
    let mut bytes = DEPTH.to_vec();
    bytes[16..24].copy_from_slice(&first.to_le_bytes());
    bytes[24..32].copy_from_slice(&last.to_le_bytes());
    let mut value = input(bytes);
    value.received_at = now;
    value
}
fn snapshot_at(id: i64) -> Seed {
    let mut bytes = SNAPSHOT.to_vec();
    bytes[52..60].copy_from_slice(&id.to_le_bytes());
    Seed {
        payload: bytes.into(),
        ..seed()
    }
}
#[test]
fn old_snapshots_keep_buffer_and_replay_in_bounded_fifo_turns() {
    use strait::connector::binance::spot::writer::RecoveryOutcome as R;
    let now = Instant::now();
    let mut sync = recovery(now, 8);
    let t1 = sync.request(now).unwrap().unwrap();
    assert_eq!(sync.depth(ranged(101, 103, now), now).unwrap(), R::Buffered);
    let retained = sync.buffered();
    assert_eq!(sync.snapshot(t1, snapshot_at(100), now).unwrap(), R::Retry);
    assert_eq!(sync.buffered(), retained);
    assert_eq!(sync.writer().state(), SequenceState::AwaitingSnapshot);
    assert!(sync.request(now).unwrap().is_none());
    let later = now + Duration::from_millis(1);
    let t2 = sync.request(later).unwrap().unwrap();
    assert_ne!(t1, t2);
    assert_eq!(
        sync.snapshot(t1, snapshot_at(999), later).unwrap(),
        R::Stale
    );
    sync.depth(ranged(104, 105, now), later).unwrap();
    let retained = sync.buffered();
    assert_eq!(
        sync.snapshot(t2, snapshot_at(100), later).unwrap(),
        R::Retry
    );
    assert_eq!(sync.buffered(), retained);
    let later = later + Duration::from_millis(1);
    let t3 = sync.request(later).unwrap().unwrap();
    assert_eq!(
        sync.snapshot(t3, snapshot_at(101), later).unwrap(),
        R::Accepted
    );
    assert_eq!(sync.replay(later).unwrap(), 1);
    assert_eq!(sync.buffered().0, 1);
    sync.depth(ranged(106, 107, now), later).unwrap();
    assert_eq!(sync.replay(later).unwrap(), 1);
    assert_eq!(sync.replay(later).unwrap(), 1);
    assert_eq!(sync.buffered(), (0, 0));
    assert_eq!(
        sync.writer().state(),
        SequenceState::Following {
            last_update_id: 107
        }
    );
    assert_eq!(
        sync.writer()
            .diagnostic_book()
            .best_bid()
            .unwrap()
            .quantity
            .units(),
        1250
    );
    assert_eq!(
        sync.depth(ranged(109, 110, now), later),
        Err(WriterError::Sync(SyncError::Gap))
    );
    assert_eq!(sync.writer().state(), SequenceState::Invalid);
}
#[test]
fn recovery_early_snapshot_limits_deadlines_and_stale_cycle() {
    use strait::connector::binance::spot::writer::RecoveryOutcome as R;
    let now = Instant::now();
    let mut sync = recovery(now, 1);
    let ticket = sync.request(now).unwrap().unwrap();
    let mut stale = snapshot_at(999);
    stale.token.sync_cycle = stale.token.sync_cycle.successor().unwrap();
    assert_eq!(sync.snapshot(ticket, stale, now).unwrap(), R::Stale);
    assert_eq!(
        sync.snapshot(ticket, snapshot_at(101), now).unwrap(),
        R::Accepted
    );
    assert_eq!(sync.writer().state(), SequenceState::AwaitingSnapshot);
    assert_eq!(sync.depth(ranged(101, 103, now), now).unwrap(), R::Accepted);
    assert_eq!(
        sync.depth(ranged(104, 105, now), now),
        Err(WriterError::RecoveryLimit)
    );
    assert_eq!(sync.buffered(), (0, 0));
    let mut sync = recovery(now, 4);
    sync.request(now).unwrap();
    assert_eq!(
        sync.tick(now + Duration::from_secs(2)),
        Err(WriterError::Age)
    );
    assert_eq!(sync.writer().state(), SequenceState::Invalid);
    let mut sync = recovery(now, 4);
    sync.depth(ranged(101, 103, now), now).unwrap();
    for attempt in 0..3 {
        let at = now + Duration::from_millis(attempt);
        let ticket = sync.request(at).unwrap().unwrap();
        assert_eq!(
            sync.snapshot(ticket, snapshot_at(99), at).unwrap(),
            R::Retry
        );
    }
    assert_eq!(
        sync.request(now + Duration::from_millis(3)),
        Err(WriterError::RecoveryLimit)
    );
}

#[test]
fn recovery_thread_snapshot_control_and_idle_owner_loss() {
    use strait::connector::binance::spot::writer::{RecoveryLimits, WriterThread};
    let limits = RecoveryLimits {
        messages: 8,
        retained_bytes: 8192,
        max_attempts: 3,
        retry_interval: Duration::from_millis(1),
        timeout: Duration::from_secs(5),
        replay_per_turn: 1,
    };
    let (mut tx, rx, monitor) = queue(
        config().generation,
        QueueLimits {
            messages: 8,
            retained_bytes: 8192,
            message_bytes: 4096,
        },
    )
    .unwrap();
    let (mut thread, observer, mut snapshots) =
        WriterThread::start(config(), limits, rx, Placement::Unpinned).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let first = loop {
        if let Some(ticket) = snapshots.request() {
            break ticket;
        }
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    };
    tx.try_push(ranged(101, 103, Instant::now())).unwrap();
    snapshots.reply(first, snapshot_at(100)).unwrap();
    let next = loop {
        if let Some(ticket) = snapshots.request()
            && ticket != first
        {
            break ticket;
        }
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    };
    tx.try_push(ranged(104, 105, Instant::now())).unwrap();
    snapshots.reply(first, snapshot_at(999)).unwrap(); // stale result never enters mailbox
    snapshots.reply(next, snapshot_at(101)).unwrap();
    while observer.current().phase != WriterPhase::Following {
        assert!(Instant::now() < deadline, "{:?}", observer.current());
        std::thread::yield_now();
    }
    assert!(monitor.failure().is_none());
    drop(snapshots); // must fence even if no more depth arrives
    let report = thread.join(Duration::from_secs(3)).unwrap();
    assert_eq!(report.received, 2);
    assert_eq!(report.replayed, 2);
    assert_eq!(
        report.recovery.writer().failure(),
        Some(WriterError::Source(Failure::SupervisorGone))
    );
    assert!(observer.current().failure.is_some());
}

#[test]
fn recovery_rejects_bytes_age_malformed_and_internal_gap() {
    use strait::connector::binance::spot::writer::{Recovery, RecoveryLimits};
    let now = Instant::now();
    let mut sync = Recovery::new(
        config(),
        RecoveryLimits {
            messages: 8,
            retained_bytes: 1,
            max_attempts: 1,
            retry_interval: Duration::from_millis(1),
            timeout: Duration::from_secs(5),
            replay_per_turn: 1,
        },
        now,
    )
    .unwrap();
    assert_eq!(
        sync.depth(ranged(101, 103, now), now),
        Err(WriterError::RecoveryLimit)
    );
    let mut sync = recovery(now, 8);
    sync.depth(ranged(101, 103, now), now).unwrap();
    assert_eq!(
        sync.depth(ranged(105, 106, now), now),
        Err(WriterError::Sync(SyncError::Gap))
    );
    let mut sync = recovery(now, 8);
    sync.depth(ranged(101, 103, now), now).unwrap();
    assert_eq!(
        sync.tick(now + Duration::from_millis(1001)),
        Err(WriterError::Age)
    );
    let mut sync = recovery(now, 8);
    let ticket = sync.request(now).unwrap().unwrap();
    let mut bad = seed();
    bad.payload = vec![0].into();
    assert!(matches!(
        sync.snapshot(ticket, bad, now),
        Err(WriterError::Decode(_))
    ));
    assert_eq!(sync.writer().state(), SequenceState::Invalid);
}

#[test]
fn recovery_thread_deadline_and_result_admission_without_depth() {
    use strait::connector::binance::spot::writer::{RecoveryLimits, WriterThread};
    for oversized in [false, true] {
        let (_tx, rx, _monitor) = queue(
            config().generation,
            QueueLimits {
                messages: 1,
                retained_bytes: 4096,
                message_bytes: 4096,
            },
        )
        .unwrap();
        let limits = RecoveryLimits {
            messages: 1,
            retained_bytes: 4096,
            max_attempts: 1,
            retry_interval: Duration::from_millis(1),
            timeout: Duration::from_millis(30),
            replay_per_turn: 1,
        };
        let (mut thread, observer, mut port) =
            WriterThread::start(config(), limits, rx, Placement::Unpinned).unwrap();
        if oversized {
            let deadline = Instant::now() + Duration::from_secs(2);
            let ticket = loop {
                if let Some(ticket) = port.request() {
                    break ticket;
                }
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            };
            let mut seed = seed();
            seed.payload = vec![0; 4097].into();
            assert_eq!(port.reply(ticket, seed), Err(WriterError::Configuration));
        }
        let report = thread.join(Duration::from_secs(2)).unwrap();
        assert_eq!(report.received, 0);
        assert!(observer.current().failure.is_some());
        if !oversized {
            assert_eq!(report.recovery.writer().failure(), Some(WriterError::Age));
        }
    }
    let now = Instant::now();
    let mut sync = recovery(now, 4);
    sync.depth(ranged(101, 103, now), now).unwrap();
    assert_eq!(
        sync.depth(ranged(104, 105, now - Duration::from_nanos(1)), now),
        Err(WriterError::Source(Failure::InvalidTime))
    );
}

#[test]
fn freshness_idle_stale_recovery_duplicate_and_cancellation() {
    use strait::connector::binance::spot::writer::{Freshness, FreshnessReason};
    let mut c = config();
    c.freshness.inactivity = Duration::from_millis(80);
    c.freshness.inactivity_timeout = Duration::from_secs(2);
    let (mut tx, rx, monitor) = queue(
        c.generation,
        QueueLimits {
            messages: 8,
            retained_bytes: 32768,
            message_bytes: 4096,
        },
    )
    .unwrap();
    let (mut owner, observer, _port) = start_with_snapshot(c, rx);
    let deadline = Instant::now() + Duration::from_secs(3);
    let wait = |state| {
        loop {
            let status = observer.current();
            let fresh = status.freshness_at(Instant::now());
            if fresh.state == state {
                return fresh;
            }
            assert!(
                Instant::now() < deadline,
                "waiting for {state:?}: {status:?}"
            );
            std::thread::yield_now();
        }
    };
    tx.try_push(input(DEPTH.to_vec())).unwrap();
    wait(Freshness::Fresh);
    assert_eq!(
        wait(Freshness::Stale).reason,
        Some(FreshnessReason::Inactivity)
    );
    // Duplicate traffic must not freshen an unchanged accepted sequence.
    tx.try_push(input(DEPTH.to_vec())).unwrap();
    while owner.received() < 2 {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_ne!(
        observer.current().freshness_at(Instant::now()).state,
        Freshness::Fresh
    );
    let mut next = DEPTH.to_vec();
    next[16..24].copy_from_slice(&104_i64.to_le_bytes());
    next[24..32].copy_from_slice(&104_i64.to_le_bytes());
    tx.try_push(input(next)).unwrap();
    wait(Freshness::Fresh);
    owner.request_stop();
    assert_eq!(monitor.failure(), Some(Failure::Cancelled));
    assert_eq!(
        observer.current().freshness_at(Instant::now()).reason,
        Some(FreshnessReason::Invalid)
    );
    owner.join(Duration::from_secs(2)).unwrap();
}

#[test]
fn freshness_early_snapshot_reconnect_deadline_needs_no_depth() {
    let mut c = config();
    c.freshness.inactivity = Duration::from_millis(5);
    c.freshness.inactivity_timeout = Duration::from_millis(30);
    let (_tx, rx, _monitor) = queue(
        c.generation,
        QueueLimits {
            messages: 1,
            retained_bytes: 4096,
            message_bytes: 4096,
        },
    )
    .unwrap();
    let (mut owner, observer, _port) = start_with_snapshot(c, rx);
    let report = owner.join(Duration::from_secs(2)).unwrap();
    assert_eq!(report.recovery.writer().failure(), Some(WriterError::Age));
    assert!(observer.current().failure.is_some());
}

#[test]
fn freshness_recovery_idle_watchdog_preempts_snapshot_wait() {
    use strait::connector::binance::spot::writer::{Freshness, RecoveryLimits, WriterThread};
    let mut c = config();
    c.freshness.inactivity = Duration::from_millis(5);
    c.freshness.inactivity_timeout = Duration::from_millis(30);
    let (_tx, rx, _) = queue(
        c.generation,
        QueueLimits {
            messages: 1,
            retained_bytes: 4096,
            message_bytes: 4096,
        },
    )
    .unwrap();
    let limits = RecoveryLimits {
        messages: 1,
        retained_bytes: 4096,
        max_attempts: 1,
        retry_interval: Duration::from_millis(1),
        timeout: Duration::from_secs(10),
        replay_per_turn: 1,
    };
    let (mut owner, observer, _port) =
        WriterThread::start(c, limits, rx, Placement::Unpinned).unwrap();
    let report = owner.join(Duration::from_secs(2)).unwrap();
    assert_eq!(report.recovery.writer().failure(), Some(WriterError::Age));
    assert_eq!(
        observer.freshness_at(Instant::now()).state,
        Freshness::Stale
    );
}
