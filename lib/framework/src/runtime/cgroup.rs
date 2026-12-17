//! Container limits and usage, read from cgroup v2.

use std::fs;
use std::thread;

use crate::number::parse_u64;

// container working set memory (current usage - inactive file cache) in bytes
pub(crate) fn container_mem_used() -> Option<u64> {
    let current = fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
    let stat = fs::read_to_string("/sys/fs/cgroup/memory.stat").ok()?;
    Some(parse_u64(current.trim()).ok()?.saturating_sub(stat_value(&stat, "inactive_file")?))
}

// reads "<key> <value>" from a cgroup stat file
fn stat_value(content: &str, key: &str) -> Option<u64> {
    content
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(' '))
        .and_then(|value| parse_u64(value.trim()).ok())
}

pub(crate) fn container_mem_max() -> Option<u64> {
    // "max" when there is no limit
    let content = fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
    let content = content.trim();
    if content == "max" { physical_mem() } else { parse_u64(content).ok() }
}

fn physical_mem() -> Option<u64> {
    let pages = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) };
    let page_size = page_size()?;
    (pages > 0).then(|| pages as u64 * page_size)
}

pub(crate) fn page_size() -> Option<u64> {
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    (page_size > 0).then_some(page_size as u64)
}

// cpu time of the entire container, in microseconds
pub(crate) fn container_cpu_time() -> Option<u64> {
    let content = fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok()?;
    stat_value(&content, "usage_usec")
}

// cpus the container can use: the cpu quota, or the cpus of the node if no quota set, as memory does
pub(crate) fn container_cpu_max() -> Option<f64> {
    // "max <period>" when there is no quota, the root cgroup has no file
    let Ok(content) = fs::read_to_string("/sys/fs/cgroup/cpu.max") else {
        return available_cpus();
    };
    let mut parts = content.split_whitespace();
    let quota = parts.next()?;
    if quota == "max" {
        return available_cpus();
    }
    let quota = parse_u64(quota).ok()?;
    let period = parse_u64(parts.next()?).ok()?;
    Some(quota as f64 / period as f64)
}

fn available_cpus() -> Option<f64> {
    thread::available_parallelism().ok().map(|cpus| cpus.get() as f64)
}
