//! Single-threaded offline CPU/allocation probe. Setup and reporting are excluded.
//! The allocator delegates unchanged layouts/pointers to System; it does not pool,
//! dereference, retain or alter allocations. Atomics measure calls, not application ordering.
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use strait::connector::session::{Generation, QueueLimits, SessionInput, queue};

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
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(probe())
}
async fn probe() -> Result<(), Box<dyn std::error::Error>> {
    let seconds: u64 = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "2".to_owned())
        .parse()?;
    let generation = Generation::new(NonZeroU64::new(1).unwrap());
    let limits = QueueLimits {
        messages: 64,
        retained_bytes: 64 * 4096,
        message_bytes: 4096,
    };
    for size in [128, 4096] {
        reset();
        ENABLED.store(true, Ordering::Relaxed);
        let start = Instant::now();
        let (mut tx, mut rx, monitor) = queue(generation, limits)?;
        let mut payload: strait::connector::session::Payload = vec![7; size].into();
        report("setup", 1, start.elapsed());
        tx.push(SessionInput {
            generation,
            received_at: Instant::now(),
            payload,
        })
        .await?;
        black_box(monitor.snapshot(Instant::now())?);
        payload = rx.pop().await?.unwrap().payload;
        let label = format!("queue_reuse_{size}");
        reset();
        ENABLED.store(true, Ordering::Relaxed);
        let start = Instant::now();
        let mut count = 0;
        while start.elapsed() < Duration::from_secs(seconds) {
            for _ in 0..1000 {
                tx.push(SessionInput {
                    generation,
                    received_at: Instant::now(),
                    payload,
                })
                .await?;
                black_box(monitor.snapshot(Instant::now())?);
                payload = rx.pop().await?.unwrap().payload;
                count += 1;
            }
        }
        report(&label, count, start.elapsed());
        reset();
        ENABLED.store(true, Ordering::Relaxed);
        let start = Instant::now();
        // Include pending payload reclamation and queue storage destruction.
        tx.push(SessionInput {
            generation,
            received_at: Instant::now(),
            payload,
        })
        .await?;
        drop(tx);
        drop(rx);
        drop(monitor);
        report("cleanup", 1, start.elapsed());
    }
    Ok(())
}
