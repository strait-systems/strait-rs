use super::ExecutionFailure;

/// Unpinned is an explicit development mode, never reported as isolated placement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placement {
    Unpinned,
    LinuxCores { reader: usize, writer: usize },
}

impl Placement {
    pub(super) fn validate(self) -> Result<(), ExecutionFailure> {
        match self {
            Self::Unpinned => Ok(()),
            Self::LinuxCores { reader, writer } => validate_cores(reader, writer),
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn validate_cores(_: usize, _: usize) -> Result<(), ExecutionFailure> {
    Err(ExecutionFailure::UnsupportedAffinity)
}

#[cfg(target_os = "linux")]
fn validate_cores(reader: usize, writer: usize) -> Result<(), ExecutionFailure> {
    if reader == writer {
        return Err(ExecutionFailure::SamePhysicalCore);
    }
    fn topology(cpu: usize) -> Result<(String, String), ExecutionFailure> {
        if cpu >= libc::CPU_SETSIZE as usize {
            return Err(ExecutionFailure::Affinity);
        }
        let base = format!("/sys/devices/system/cpu/cpu{cpu}/topology");
        let package = std::fs::read_to_string(format!("{base}/physical_package_id"))
            .map_err(|_| ExecutionFailure::Affinity)?;
        let core = std::fs::read_to_string(format!("{base}/core_id"))
            .map_err(|_| ExecutionFailure::Affinity)?;
        Ok((package, core))
    }
    if topology(reader)? == topology(writer)? {
        return Err(ExecutionFailure::SamePhysicalCore);
    }
    Ok(())
}

pub(super) fn bind(
    placement: Placement,
    reader_role: bool,
) -> Result<Option<usize>, ExecutionFailure> {
    match placement {
        Placement::Unpinned => Ok(None),
        Placement::LinuxCores { reader, writer } => {
            let cpu = if reader_role { reader } else { writer };
            bind_linux(cpu)?;
            Ok(Some(cpu))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn bind_linux(_: usize) -> Result<(), ExecutionFailure> {
    Err(ExecutionFailure::UnsupportedAffinity)
}

#[cfg(target_os = "linux")]
fn bind_linux(cpu: usize) -> Result<(), ExecutionFailure> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(ExecutionFailure::Affinity);
    }
    // SAFETY: cpu_set_t is a C bitset for which all-zero is valid. CPU_SET is
    // called only for a checked index. Both sched calls receive valid pointers
    // with the exact struct size; pid 0 refers to this calling OS thread.
    unsafe {
        let mut requested: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut requested);
        libc::CPU_SET(cpu, &mut requested);
        if libc::sched_setaffinity(0, std::mem::size_of_val(&requested), &requested) != 0 {
            return Err(ExecutionFailure::Affinity);
        }
        let mut actual: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of_val(&actual), &mut actual) != 0
            || !libc::CPU_ISSET(cpu, &actual)
            || libc::CPU_COUNT(&actual) != 1
        {
            return Err(ExecutionFailure::Affinity);
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(super) fn thread_cpu_time() -> Option<std::time::Duration> {
    None
}

#[cfg(target_os = "linux")]
pub(super) fn thread_cpu_time() -> Option<std::time::Duration> {
    // SAFETY: timespec is valid zero-initialized storage; the syscall writes only
    // within this struct. The thread CPU clock refers to the calling thread.
    let time = unsafe {
        let mut time: libc::timespec = std::mem::zeroed();
        if libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) != 0 {
            return None;
        }
        time
    };
    let seconds = u64::try_from(time.tv_sec).ok()?;
    let nanos = u32::try_from(time.tv_nsec).ok()?;
    if nanos >= 1_000_000_000 {
        return None;
    }
    Some(std::time::Duration::new(seconds, nanos))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    #[test]
    fn rejects_same_cpu_and_out_of_range_bitset_index() {
        assert_eq!(
            validate_cores(0, 0),
            Err(ExecutionFailure::SamePhysicalCore)
        );
        assert_eq!(
            bind_linux(libc::CPU_SETSIZE as usize),
            Err(ExecutionFailure::Affinity)
        );
    }
}
