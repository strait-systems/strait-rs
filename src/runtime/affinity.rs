//! Apply and verify configured CPU placement before worker initialization.

/// Placement observed on the pipeline thread before initialization.
#[derive(Debug, PartialEq, Eq)]
pub enum Placement {
    /// The OS controls placement. No CPU or isolation claim is made.
    Inherited,
    Pinned {
        logical_cpu: usize,
        /// Linux CPU list including this CPU and its SMT siblings. Missing
        /// topology is unknown. The list does not indicate sibling occupancy.
        thread_siblings: Option<Box<str>>,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum PlacementError {
    Unsupported,
    OutOfRange,
    OutsideInheritedMask,
    ReadMask(std::io::ErrorKind),
    SetMask(std::io::ErrorKind),
    ReadCpu(std::io::ErrorKind),
    VerificationFailed,
}

#[cfg(not(target_os = "linux"))]
pub(super) fn pin(_: usize) -> Result<Placement, PlacementError> {
    Err(PlacementError::Unsupported)
}

#[cfg(target_os = "linux")]
pub(super) fn pin(logical_cpu: usize) -> Result<Placement, PlacementError> {
    use std::io;

    if logical_cpu >= libc::CPU_SETSIZE as usize {
        return Err(PlacementError::OutOfRange);
    }
    let allowed = current_mask()?;
    // SAFETY: Both bit operations use a checked index. A zeroed cpu_set_t
    // is an empty mask. PID 0 targets only this calling thread and the
    // kernel reads exactly the supplied mask storage during the call.
    unsafe {
        if !libc::CPU_ISSET(logical_cpu, &allowed) {
            return Err(PlacementError::OutsideInheritedMask);
        }
        let mut requested: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(logical_cpu, &mut requested);
        if libc::sched_setaffinity(0, size_of_val(&requested), &requested) != 0 {
            return Err(PlacementError::SetMask(io::Error::last_os_error().kind()));
        }
    }
    let thread_siblings = siblings(logical_cpu);
    let actual = current_mask()?;
    // SAFETY: The mask is initialized and the index was checked above.
    // sched_getcpu takes no pointers and samples the calling thread.
    unsafe {
        if libc::CPU_COUNT(&actual) != 1 || !libc::CPU_ISSET(logical_cpu, &actual) {
            return Err(PlacementError::VerificationFailed);
        }
        let observed = libc::sched_getcpu();
        if observed < 0 {
            return Err(PlacementError::ReadCpu(io::Error::last_os_error().kind()));
        }
        if observed as usize != logical_cpu {
            return Err(PlacementError::VerificationFailed);
        }
    }
    Ok(Placement::Pinned {
        logical_cpu,
        thread_siblings,
    })
}

#[cfg(target_os = "linux")]
fn current_mask() -> Result<libc::cpu_set_t, PlacementError> {
    // SAFETY: Zero initialization also clears any bytes beyond the kernel's
    // mask. The pointer is writable for the full size of the supplied buffer.
    unsafe {
        let mut mask: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, size_of_val(&mask), &mut mask) != 0 {
            return Err(PlacementError::ReadMask(
                std::io::Error::last_os_error().kind(),
            ));
        }
        Ok(mask)
    }
}

#[cfg(target_os = "linux")]
fn siblings(logical_cpu: usize) -> Option<Box<str>> {
    use std::{fs::File, io::Read};

    let path = format!("/sys/devices/system/cpu/cpu{logical_cpu}/topology/thread_siblings_list");
    let mut list = String::new();
    File::open(path)
        .ok()?
        .take(4097)
        .read_to_string(&mut list)
        .ok()?;
    if list.len() > 4096 || !list.ends_with('\n') {
        return None;
    }
    list.pop();
    (!list.is_empty()).then(|| list.into_boxed_str())
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn cannot_widen_an_inherited_single_cpu_mask() {
    // Keep the temporary mask local to a disposable thread.
    std::thread::spawn(|| {
        // SAFETY: This call only samples the calling thread's CPU.
        let current = usize::try_from(unsafe { libc::sched_getcpu() }).unwrap();
        pin(current).unwrap();
        let other = if current == 0 { 1 } else { 0 };
        assert_eq!(pin(other), Err(PlacementError::OutsideInheritedMask));
    })
    .join()
    .unwrap();
}
