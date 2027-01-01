use std::time::Duration;
use strait::connector::pipeline::IdleStrategy;

/// Select the same worker wait policy for synthetic and loopback scheduling probes.
pub fn idle_strategy() -> IdleStrategy {
    match std::env::var("STRAIT_TEST_IDLE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("park") => IdleStrategy::Park,
        Ok("poll" | "spin") => IdleStrategy::BusyPoll,
        Ok(micros) => IdleStrategy::PollThenPark {
            idle_poll_duration: Duration::from_micros(
                micros.parse().expect("expected park, poll or microseconds"),
            ),
        },
        Err(error) => panic!("{error}"),
    }
}
