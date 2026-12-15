//! Live look at what the app runs in: readings of the container and the process for `GET /_sys/runtime`
//! (`spec/runtime.md`), the thread dump for `GET /_sys/thread` (`spec/thread_dump.md`).

use std::fmt::Display;
use std::fmt::Write as _;
use std::fs;
use std::time::Duration;
use std::time::Instant;

use tokio::runtime::Handle;
use tokio::time::sleep;

use crate::runtime::cgroup::container_cpu_max;
use crate::runtime::cgroup::container_cpu_time;
use crate::runtime::cgroup::container_mem_max;
use crate::runtime::cgroup::container_mem_used;

pub(crate) mod cgroup;
pub(crate) mod thread;

const CPU_SAMPLE: Duration = Duration::from_millis(100);

/// Everything is read as the request is handled, a reading whose source is missing is skipped.
pub(crate) async fn dump() -> String {
    let (container_cpu_usage, process_cpu_usage) = cpu_usage().await;

    let mut dump = String::with_capacity(4096);

    dump.push_str("# cpu\n");
    stat(&mut dump, "container_cpu_usage", container_cpu_usage);
    stat(&mut dump, "process_cpu_usage", process_cpu_usage);

    dump.push_str("\n# memory\n");
    stat(&mut dump, "container_mem_max", container_mem_max());
    stat(&mut dump, "container_mem_used", container_mem_used());

    dump.push_str("\n# fd\n");
    stat(&mut dump, "open_fds", fs::read_dir("/proc/self/fd").ok().map(Iterator::count));
    stat(&mut dump, "max_fds", max_fds());

    if let Ok(handle) = Handle::try_current() {
        let metrics = handle.metrics();
        dump.push_str("\n# runtime\n");
        stat(&mut dump, "runtime_workers", Some(metrics.num_workers()));
        stat(&mut dump, "runtime_alive_tasks", Some(metrics.num_alive_tasks()));
        stat(&mut dump, "runtime_global_queue_depth", Some(metrics.global_queue_depth()));
    }

    for path in [
        "/proc/loadavg",
        "/proc/self/status",
        "/sys/fs/cgroup/cpu.pressure",
        "/sys/fs/cgroup/memory.pressure",
        "/sys/fs/cgroup/memory.events",
        "/sys/fs/cgroup/memory.stat",
        "/proc/net/sockstat",
        "/proc/net/snmp",
        "/proc/net/netstat",
    ] {
        file(&mut dump, path);
    }

    dump
}

// percent of the cpu quota over CPU_SAMPLE, from its own two readings, the metrics collector's window is not touched
async fn cpu_usage() -> (Option<u64>, Option<u64>) {
    let start = Instant::now();
    let container_cpu_time_start = container_cpu_time();
    let process_cpu_time_start = process_cpu_time();
    sleep(CPU_SAMPLE).await;
    let wall_elapsed = start.elapsed().as_micros() as f64;
    let cpu_max = container_cpu_max().unwrap_or(1.0);

    let usage = |from: Option<u64>, to: Option<u64>| {
        Some((to?.saturating_sub(from?) as f64 / wall_elapsed / cpu_max * 100.0).round() as u64)
    };
    (usage(container_cpu_time_start, container_cpu_time()), usage(process_cpu_time_start, process_cpu_time()))
}

// in microseconds. not /proc/self/stat as the collector reads, clock ticks (10ms) are too coarse for CPU_SAMPLE
fn process_cpu_time() -> Option<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: time is a valid timespec to write to
    let result = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &raw mut time) };
    (result == 0).then(|| time.tv_sec as u64 * 1_000_000 + time.tv_nsec as u64 / 1000)
}

fn max_fds() -> Option<u64> {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: limit is a valid rlimit to write to
    let result = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
    (result == 0).then_some(limit.rlim_cur)
}

fn stat(dump: &mut String, key: &str, value: Option<impl Display>) {
    if let Some(value) = value {
        let _result = writeln!(dump, "{key}={value}");
    }
}

// the file as the kernel writes it under `# <path>`: names and units differ between kernels, the reader knows them
fn file(dump: &mut String, path: &str) {
    if let Ok(content) = fs::read_to_string(path) {
        let _result = writeln!(dump, "\n# {path}\n{}", content.trim_end());
    }
}

#[cfg(test)]
mod tests {
    use std::hint::black_box;

    use crate::runtime::process_cpu_time;

    #[test]
    fn process_cpu_time_advances() {
        let start = process_cpu_time().expect("process cpu time");
        let mut sum = 0_u64;
        for i in 0..5_000_000_u64 {
            sum = black_box(sum.wrapping_add(i));
        }
        assert!(process_cpu_time().expect("process cpu time") > start, "sum={sum}");
    }
}
