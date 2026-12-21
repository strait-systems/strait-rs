//! Pure bounded retry policy. Caller supplies monotonic time and jitter samples.
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub max_retries: u32,
    pub window: Duration,
    pub attempts_per_window: usize,
    pub stable_interval: Duration,
    pub progress_timeout: Duration,
    pub join_timeout: Duration,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("invalid retry settings or clock")]
    Configuration,
    #[error("retry budget exhausted")]
    Exhausted,
    #[error("jitter source exhausted or invalid")]
    Jitter,
}
pub trait Jitter {
    fn next_u64(&mut self) -> Option<u64>;
}
impl<F: FnMut() -> Option<u64>> Jitter for F {
    fn next_u64(&mut self) -> Option<u64> {
        self()
    }
}
/// A mature per-instance RNG seeded by the OS once during setup. Seed failure is
/// explicit. It is used only for scheduling, outside market-data processing.
pub struct EntropyJitter {
    rng: rand::rngs::StdRng,
}
impl EntropyJitter {
    pub fn new() -> Result<Self, Error> {
        use rand::SeedableRng;
        Ok(Self {
            rng: rand::rngs::StdRng::try_from_os_rng().map_err(|_| Error::Jitter)?,
        })
    }
}
impl Jitter for EntropyJitter {
    fn next_u64(&mut self) -> Option<u64> {
        use rand::RngCore;
        Some(self.rng.next_u64())
    }
}
pub struct Policy {
    config: Config,
    attempts: VecDeque<Instant>,
    failures: u32,
    last: Option<Instant>,
}
impl Policy {
    pub fn new(config: Config, now: Instant) -> Result<Self, Error> {
        if config.initial_delay.is_zero()
            || config.initial_delay > config.max_delay
            || config.max_delay.as_nanos() >= u128::from(u64::MAX)
            || config.attempts_per_window == 0
            || [
                config.window,
                config.stable_interval,
                config.progress_timeout,
                config.join_timeout,
            ]
            .into_iter()
            .any(|d| d.is_zero() || now.checked_add(d).is_none())
            || now.checked_add(config.max_delay).is_none()
        {
            return Err(Error::Configuration);
        }
        let mut attempts = VecDeque::new();
        attempts
            .try_reserve_exact(config.attempts_per_window)
            .map_err(|_| Error::Configuration)?;
        Ok(Self {
            config,
            attempts,
            failures: 0,
            last: None,
        })
    }
    fn clock(&mut self, now: Instant) -> Result<(), Error> {
        if self.last.is_some_and(|previous| now < previous) {
            return Err(Error::Configuration);
        }
        self.last = Some(now);
        Ok(())
    }
    pub fn admit(&mut self, now: Instant) -> Result<(), Error> {
        self.clock(now)?;
        while self
            .attempts
            .front()
            .is_some_and(|at| now.duration_since(*at) >= self.config.window)
        {
            self.attempts.pop_front();
        }
        if self.attempts.len() >= self.config.attempts_per_window {
            return Err(Error::Exhausted);
        }
        self.attempts.push_back(now);
        Ok(())
    }
    /// First failure uses initial_delay. Minimum admission time precedes jitter.
    pub fn failed(
        &mut self,
        now: Instant,
        minimum: Instant,
        jitter: &mut impl Jitter,
    ) -> Result<Instant, Error> {
        self.clock(now)?;
        self.failures = self.failures.checked_add(1).ok_or(Error::Exhausted)?;
        if self.failures > self.config.max_retries {
            return Err(Error::Exhausted);
        }
        let initial = u64::try_from(self.config.initial_delay.as_nanos())
            .map_err(|_| Error::Configuration)?;
        let factor = 1_u64.checked_shl(self.failures - 1).unwrap_or(u64::MAX);
        let cap = initial.saturating_mul(factor).min(
            u64::try_from(self.config.max_delay.as_nanos()).map_err(|_| Error::Configuration)?,
        );
        let bound = cap + 1; // max_delay < u64::MAX nanoseconds was validated.
        let threshold = u64::try_from((u128::from(u64::MAX) + 1) % u128::from(bound))
            .map_err(|_| Error::Configuration)?;
        for _ in 0..16 {
            let sample = jitter.next_u64().ok_or(Error::Jitter)?;
            if sample >= threshold {
                return minimum
                    .max(now)
                    .checked_add(Duration::from_nanos(sample % bound))
                    .ok_or(Error::Configuration);
            }
        }
        Err(Error::Jitter)
    }
    /// Stable operational sequence/progress observation, not a Fresh consumer view.
    pub fn reset_failures(&mut self) {
        self.failures = 0;
    }
    pub fn failures(&self) -> u32 {
        self.failures
    }
    pub fn config(&self) -> Config {
        self.config
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn settings() -> Config {
        Config {
            initial_delay: Duration::from_nanos(7),
            max_delay: Duration::from_nanos(31),
            max_retries: 100,
            window: Duration::from_secs(1),
            attempts_per_window: 2,
            stable_interval: Duration::from_secs(1),
            progress_timeout: Duration::from_millis(100),
            join_timeout: Duration::from_secs(1),
        }
    }
    #[test]
    fn cap_budget_clock_and_minimum_are_exact() {
        let now = Instant::now();
        let mut p = Policy::new(settings(), now).unwrap();
        p.admit(now).unwrap();
        p.admit(now).unwrap();
        assert_eq!(p.admit(now), Err(Error::Exhausted));
        let minimum = now + Duration::from_secs(2);
        let mut random = || Some(u64::MAX);
        for cap in [7, 14, 28, 31, 31] {
            let at = p.failed(now, minimum, &mut random).unwrap();
            assert!(at >= minimum && at <= minimum + Duration::from_nanos(cap));
        }
        p.reset_failures();
        assert_eq!(p.failures(), 0);
        assert_eq!(p.admit(now), Err(Error::Exhausted));
        p.admit(now + Duration::from_secs(1)).unwrap();
        assert_eq!(p.admit(now), Err(Error::Configuration));
        let mut p = Policy::new(settings(), now).unwrap();
        assert_eq!(p.failed(now, now, &mut || Some(0)).unwrap(), now);
    }
    #[test]
    fn finite_entropy_and_retry_exhaustion() {
        let now = Instant::now();
        let mut config = settings();
        config.max_retries = 0;
        assert_eq!(
            Policy::new(config, now)
                .unwrap()
                .failed(now, now, &mut || Some(1)),
            Err(Error::Exhausted)
        );
        let mut config = settings();
        config.initial_delay = Duration::from_nanos(8);
        assert_eq!(
            Policy::new(config, now)
                .unwrap()
                .failed(now, now, &mut || Some(0)),
            Err(Error::Jitter)
        );
        config.max_delay = Duration::MAX;
        assert!(Policy::new(config, now).is_err());
    }
}
