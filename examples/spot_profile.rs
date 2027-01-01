//! Local CPU/allocation probe. WebSocket counters include the Tokio driver. Setup and reporting are excluded.
//! The allocator delegates unchanged layouts/pointers to System; it does not pool,
//! dereference, retain or alter allocations. Atomics measure calls, not application ordering.
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use strait::connector::binance::spot::sbe::{DecodeLimits, Decoder, Scales};
use strait::market_data::{InstrumentCatalog, InstrumentId, Scale};

struct CountingAllocator;
static ENABLED: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static REALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static FREES: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static FREED_BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: Every operation delegates the original valid arguments directly to System.
// Instrumentation uses allocation-free atomics and never unwinds. Results and ownership
// are unchanged, including null allocation/reallocation results.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller supplies a valid Layout; System implements GlobalAlloc.
        let ptr = unsafe { System.alloc(layout) };
        if ENABLED.load(Ordering::Relaxed) && !ptr.is_null() {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if ENABLED.load(Ordering::Relaxed) {
            FREES.fetch_add(1, Ordering::Relaxed);
            FREED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        // SAFETY: Caller provides a live System allocation with its original Layout.
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: Caller satisfies System's reallocation contract; arguments unchanged.
        let result = unsafe { System.realloc(ptr, layout, size) };
        if ENABLED.load(Ordering::Relaxed) {
            REALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            if !result.is_null() {
                ALLOCATED_BYTES.fetch_add(size as u64, Ordering::Relaxed);
                FREED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
            }
        }
        result
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn reset() {
    for counter in [
        &ALLOCATIONS,
        &REALLOCATIONS,
        &FREES,
        &ALLOCATED_BYTES,
        &FREED_BYTES,
    ] {
        counter.store(0, Ordering::Relaxed);
    }
}

fn report(label: &str, count: u64, elapsed: Duration) {
    ENABLED.store(false, Ordering::Relaxed);
    println!(
        "{label}: operations={count} elapsed_ns={} allocations={} reallocations={} frees={} allocated_bytes={} freed_bytes={}",
        elapsed.as_nanos(),
        ALLOCATIONS.load(Ordering::Relaxed),
        REALLOCATIONS.load(Ordering::Relaxed),
        FREES.load(Ordering::Relaxed),
        ALLOCATED_BYTES.load(Ordering::Relaxed),
        FREED_BYTES.load(Ordering::Relaxed)
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let seconds: u64 = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "2".to_owned())
        .parse()?;
    let duration = Duration::from_secs(seconds);
    if std::env::args().nth(2).as_deref() == Some("websocket") {
        profile_websocket(duration);
        return Ok(());
    }
    if std::env::args().nth(2).as_deref() == Some("lifecycle") {
        return profile_lifecycle(duration);
    }
    if std::env::args().nth(2).as_deref() == Some("fifo") {
        return profile_fifo(duration);
    }
    if std::env::args().nth(2).as_deref() == Some("l2") {
        return profile_l2(duration);
    }
    if std::env::args().nth(2).as_deref() == Some("views") {
        return profile_views(duration);
    }
    let limits = DecodeLimits {
        max_message_bytes: 4096,
        max_levels: 16,
        max_symbol_bytes: 32,
        max_rate_limits: 8,
    };
    let scales = Scales {
        price: Scale::new(2)?,
        quantity: Scale::new(3)?,
    };
    println!(
        "layout: price_bytes={} quantity_bytes={} level_bytes={}",
        std::mem::size_of::<strait::market_data::Price>(),
        std::mem::size_of::<strait::market_data::Quantity>(),
        std::mem::size_of::<strait::market_data::Level>(),
    );
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let setup = Instant::now();
    let mut storage = Decoder::new(limits)?;
    report("storage_setup", 1, setup.elapsed());
    // Warm-up all paths before measuring.
    let depth_bytes = include_bytes!("../tests/fixtures/binance/spot/depth.bin");
    let snapshot_bytes = include_bytes!("../tests/fixtures/binance/spot/snapshot.bin");
    let error_bytes = include_bytes!("../tests/fixtures/binance/spot/rate-limit.bin");
    storage.decode_depth(depth_bytes, "BTCUSDT", scales)?;
    storage.decode_snapshot(snapshot_bytes, "snap1", scales)?;
    for mode in 0..3 {
        reset();
        ENABLED.store(true, Ordering::Relaxed);
        let start = Instant::now();
        let mut count = 0;
        while start.elapsed() < duration {
            for _ in 0..1000 {
                match mode {
                    0 => {
                        let d = storage.decode_depth(black_box(depth_bytes), "BTCUSDT", scales)?;
                        black_box((d.bids, d.asks, d.last_update_id));
                    }
                    1 => {
                        black_box(storage.decode_snapshot(
                            black_box(snapshot_bytes),
                            "snap1",
                            scales,
                        )?);
                    }
                    _ => {
                        black_box(storage.decode_snapshot(
                            black_box(error_bytes),
                            "snap1",
                            scales,
                        )?);
                    }
                }
                count += 1;
            }
        }
        report(
            ["depth_3_levels", "ws_snapshot_3_levels", "ws_error"][mode],
            count,
            start.elapsed(),
        );
    }
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let cleanup = Instant::now();
    drop(storage);
    report("storage_cleanup", 1, cleanup.elapsed());
    Ok(())
}

/// Register the same normalized Spot instrument for storage and view probes.
fn spot_instrument(
    catalog: &mut InstrumentCatalog<'static>,
) -> Result<(InstrumentId, Scales), Box<dyn std::error::Error>> {
    use strait::market_data::{Instrument, InstrumentKey, Precision, Product, QuantityUnit, Venue};
    let scales = Scales {
        price: Scale::new(2)?,
        quantity: Scale::new(3)?,
    };
    let instrument = catalog.register(Instrument {
        key: InstrumentKey {
            venue: Venue::Binance,
            product: Product::Spot,
            symbol: "BTCUSDT",
        },
        precision: Precision::new(scales, (1, -2), (1, -3))?,
        quantity_unit: QuantityUnit::BaseAsset,
    })?;
    Ok((instrument, scales))
}

/// Count setup, repeated deep churn, overflow recovery and reclamation separately.
fn profile_l2(duration: Duration) -> Result<(), Box<dyn std::error::Error>> {
    use strait::book::l2::{Book, BookConfig, BookError};
    use strait::market_data::{
        BookAction, Level, NumericError, Price, Quantity, ValidatedSnapshot,
    };
    let mut catalog = InstrumentCatalog::new(1);
    let (instrument, scales) = spot_instrument(&mut catalog)?;
    let level = |price, quantity| -> Result<Level, NumericError> {
        Ok(Level {
            price: Price::from_sbe(price, -2, scales.price)?,
            quantity: Quantity::from_sbe(quantity, -3, scales.quantity)?,
        })
    };
    let config = BookConfig::default();
    let capacity = i64::try_from(config.max_levels_per_side)?;
    let bids = (0..capacity)
        .map(|offset| level(6500000 - offset, 1))
        .collect::<Result<Vec<_>, _>>()?;
    let asks = (0..capacity)
        .map(|offset| level(6500100 + offset, 1))
        .collect::<Result<Vec<_>, _>>()?;
    let snapshot = BookAction::snapshot(instrument, ValidatedSnapshot::new(scales, &bids, &asks)?);
    let pair = [level(6500001 - capacity, 0)?, level(6500001 - capacity, 1)?];
    let churn = BookAction::update(instrument, scales, &pair, &[]);
    let extra = [level(6500001, 1)?];
    let overflow = BookAction::update(instrument, scales, &extra, &[]);
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let setup = Instant::now();
    let mut book = Book::new(instrument, scales, config)?;
    report("l2_setup", 1, setup.elapsed());
    book.apply(snapshot)?;
    book.apply(churn)?;
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let start = Instant::now();
    let mut count = 0;
    while start.elapsed() < duration {
        for _ in 0..100 {
            book.apply(black_box(churn))?;
            black_box(&book);
        }
        count += 100;
    }
    report("l2_deep", count, start.elapsed());
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let recovery = Instant::now();
    for _ in 0..1000 {
        if book.apply(black_box(overflow)) != Err(BookError::Capacity) {
            return Err("expected full side".into());
        }
        book.apply(black_box(snapshot))?;
        black_box(&book);
    }
    report("l2_overflow_replace", 1000, recovery.elapsed());
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let cleanup = Instant::now();
    drop(book);
    report("l2_drop", 1, cleanup.elapsed());
    Ok(())
}

fn profile_views(duration: Duration) -> Result<(), Box<dyn std::error::Error>> {
    use strait::market_data::{
        CycleToken, Freshness, FreshnessLimits, QueueEvidence, Validity, ViewMetadata, ViewVersions,
    };
    let mut catalog = InstrumentCatalog::new(1);
    let (instrument, _) = spot_instrument(&mut catalog)?;
    let mut versions = ViewVersions::new(
        instrument,
        FreshnessLimits {
            max_queue_age: Duration::from_millis(2),
            max_depth_age: Duration::from_millis(10),
            max_view_age: Duration::from_millis(5),
        },
    );
    println!(
        "layout: metadata_bytes={} freshness_bytes={} queue_bytes={}",
        size_of::<ViewMetadata>(),
        size_of::<Freshness>(),
        size_of::<QueueEvidence>()
    );
    let cycle = CycleToken {
        connection_generation: 1,
        sync_cycle: 1,
    };
    let now = Instant::now();
    let mut issue_and_read = || {
        let view = versions
            .next(
                black_box(cycle),
                Validity::Live,
                Some(black_box(now)),
                black_box(QueueEvidence::OldestReceivedAt(now)),
                black_box(now),
            )
            .ok_or("version exhausted")?;
        let snapshot = black_box(*black_box(&view));
        black_box(snapshot.freshness_at(black_box(now)));
        black_box(snapshot.is_live_and_fresh_at(black_box(now)));
        Ok::<_, &'static str>(())
    };
    issue_and_read()?;
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let start = Instant::now();
    let mut count = 0;
    while start.elapsed() < duration {
        for _ in 0..1000 {
            issue_and_read()?;
        }
        count += 1000;
    }
    report("view_issue_copy_and_check", count, start.elapsed());
    Ok(())
}

fn profile_fifo(duration: Duration) -> Result<(), Box<dyn std::error::Error>> {
    use strait::connector::pipeline::queue::{Limits, ReaderQueue, Source};

    let fixture = include_bytes!("../tests/fixtures/binance/spot/depth-128.bin");
    let limits = Limits {
        items: 32,
        retained_bytes: 32 * fixture.len(),
    };
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let setup = Instant::now();
    let mut queue = ReaderQueue::new(
        Source {
            slot_index: 0,
            generation: 1,
        },
        limits,
    )?;
    let mut buffers = vec![fixture.to_vec(); limits.items];
    report("fifo_and_buffers", 1, setup.elapsed());
    let source = queue.source();
    let received_at = Instant::now();
    let mut transfer = || -> Result<(), Box<dyn std::error::Error>> {
        for payload in buffers.drain(..) {
            queue.enqueue(black_box(source), received_at, payload)?;
        }
        for _ in 0..limits.items {
            buffers.push(black_box(queue.dequeue()?.ok_or("missing input")?).into_payload());
        }
        Ok(())
    };
    transfer()?;
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let start = Instant::now();
    let mut messages = 0;
    while start.elapsed() < duration {
        transfer()?;
        messages += 32;
    }
    report("fifo_transfer", messages, start.elapsed());
    for payload in buffers.drain(..) {
        queue.enqueue(source, received_at, payload)?;
    }
    reset();
    ENABLED.store(true, Ordering::Relaxed);
    let cleanup = Instant::now();
    queue.reconnect(2)?;
    report("fifo_reconnect", 1, cleanup.elapsed());
    Ok(())
}

/// Measure transfers through the worker loop with recycled buffers and no socket I/O.
fn profile_lifecycle(duration: Duration) -> Result<(), Box<dyn std::error::Error>> {
    use strait::{
        connector::pipeline::{
            DepthMessage, PhaseBudget, Pipeline, Reader, TurnBudget, Writer,
            queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
        },
        runtime::{PendingJoin, Startup, Worker, WorkerExit},
    };

    // Keep outstanding handles in the fatal CLI error through process teardown.
    #[derive(Debug, thiserror::Error)]
    enum JoinFailure {
        #[error("could not start join: {0}")]
        Start(std::io::Error, Worker<&'static str>),
        #[error("join unconfirmed: {0}")]
        Pending(std::sync::mpsc::RecvTimeoutError, PendingJoin<&'static str>),
    }

    const BURST: usize = 32;
    use std::{cell::RefCell, rc::Rc};

    // Only the probe shares its preallocated buffers between the local endpoints.
    type Buffers = Rc<RefCell<Vec<Vec<u8>>>>;
    /// Feeds the pipeline from a fixed buffer pool and pauses after exhausting it.
    struct BurstReader {
        buffers: Buffers,
        /// Wait for the writer to return the entire pool before resuming reception.
        draining: bool,
        received_at: Instant,
    }

    impl Reader for BurstReader {
        type Error = &'static str;

        fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, Self::Error> {
            let mut buffers = self.buffers.borrow_mut();
            if self.draining && buffers.len() < BURST {
                return Ok(None);
            }
            let payload = buffers.pop().ok_or("missing buffer")?;
            self.draining = buffers.is_empty();
            Ok(Some(DepthMessage {
                source: black_box(source),
                received_at: self.received_at,
                payload,
            }))
        }

        fn stop_generation(&mut self, _: Source) {}
    }

    /// Counts completed deliveries and returns each payload to the local reader pool.
    struct Transfers {
        buffers: Buffers,
        processed: u64,
        start: Option<Instant>,
    }

    impl Writer for Transfers {
        type Error = &'static str;

        /// Recycle each payload and start measurement only after the first burst has drained.
        fn process_depth(
            &mut self,
            input: DepthInput,
            _queue: &ReaderQueue,
        ) -> Result<(), Self::Error> {
            self.buffers
                .borrow_mut()
                .push(black_box(input).into_payload());
            self.processed += 1;
            if self.start.is_none() && self.processed == BURST as u64 {
                reset();
                ENABLED.store(true, Ordering::Relaxed);
                self.start = Some(Instant::now());
                self.processed = 0;
            }
            Ok(())
        }

        fn invalidate_source(&mut self, _: Source, _: Loss) -> Result<(), Self::Error> {
            Err("unexpected loss")
        }

        fn shutdown(&mut self) {
            if let Some(start) = self.start {
                report("lifecycle", self.processed, start.elapsed());
            }
        }
    }

    let mut worker = Worker::spawn(|_| {
        let fixture = include_bytes!("../tests/fixtures/binance/spot/depth-128.bin");
        let limits = Limits {
            items: BURST,
            retained_bytes: BURST * fixture.len(),
        };
        let config = ReaderConfig::new(1, limits).map_err(|_| "invalid share")?;
        let buffers = Rc::new(RefCell::new(vec![fixture.to_vec(); BURST]));
        let reader = BurstReader {
            buffers: Rc::clone(&buffers),
            draining: false,
            received_at: Instant::now(),
        };
        let writer = Transfers {
            buffers,
            processed: 0,
            start: None,
        };
        let pipeline =
            Pipeline::new(limits, vec![(config, reader)], writer).map_err(|_| "setup failed")?;
        let mut budget = TurnBudget::default();
        if let Ok(value) = std::env::var("STRAIT_TEST_BATCH") {
            let messages = value.parse().map_err(|_| "invalid batch size")?;
            let phase =
                PhaseBudget::new(messages, Duration::from_micros(50)).ok_or("empty phase")?;
            budget = TurnBudget {
                receive: phase,
                process: phase,
            };
        }
        Ok(pipeline.into_run_with_budget(budget))
    })?;
    let timeout = Duration::from_secs(5);
    let startup = worker.startup_until(Instant::now() + timeout);
    if startup == Startup::Ready {
        std::thread::sleep(duration);
    }
    worker.request_stop();
    // Keep join-helper allocation outside the process-wide transfer counters.
    let deadline = Instant::now() + timeout;
    while !worker.has_exited() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    let outcome = worker
        .shutdown()
        .map_err(|(error, worker)| Box::new(JoinFailure::Start(error, worker)))?
        .wait_until(deadline)
        .map_err(|(error, pending)| Box::new(JoinFailure::Pending(error, pending)))?
        .map_err(|_| "worker panicked")?;
    match outcome {
        WorkerExit::Finished(Ok(())) if startup == Startup::Ready => Ok(()),
        _ => Err(format!("lifecycle probe failed: {startup:?}, {outcome:?}").into()),
    }
}

#[path = "../tests/support/websocket_load.rs"]
mod websocket_load;

/// Count process-wide allocations during warmed loopback transfers.
fn profile_websocket(duration: Duration) {
    for (messages, bytes, label) in [(1, 98, "ws_1x98"), (8, 2098, "ws_8x2098")] {
        let mut burst = websocket_load::Burst::new(messages, bytes);
        for _ in 0..100 {
            burst.transfer();
        }
        reset();
        ENABLED.store(true, Ordering::Relaxed);
        let start = Instant::now();
        let mut count = 0;
        while start.elapsed() < duration {
            burst.transfer();
            count += u64::from(messages);
        }
        report(label, count, start.elapsed());
    }
}
