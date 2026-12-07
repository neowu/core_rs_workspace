use std::borrow::Cow;
use std::fs;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use tokio::runtime::Handle;
use tokio::runtime::RuntimeMetrics;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::appender::Message;
use crate::cgroup::container_cpu_max;
use crate::cgroup::container_cpu_time;
use crate::cgroup::container_mem_max;
use crate::cgroup::container_mem_used;
use crate::cgroup::page_size;
use crate::exception::Severity;
use crate::log::id_generator;
use crate::metrics::Metrics;
use crate::metrics::error_code;
use crate::number::parse_u64;
use crate::time::DateTime;
use crate::write_str;

type Collector = Box<dyn Fn(&mut Metrics) + Send>;

// stats of the latest record, for `GET /_sys/stats`. the endpoint cannot run the collectors itself,
// reading a stat resets its window (cpu time delta, `Counter::max()`) and would take it from the record
static LATEST: Mutex<Latest> = Mutex::new(Latest { timestamp: None, stats: Vec::new() });

struct Latest {
    timestamp: Option<DateTime>,
    stats: Vec<(Cow<'static, str>, u64)>,
}

// clone_from reuses the buffer and keys are borrowed, so nothing is allocated once it has grown
fn publish(metrics: &Metrics) {
    let mut latest = LATEST.lock().unwrap();
    latest.timestamp = Some(metrics.timestamp);
    latest.stats.clone_from(&metrics.stats);
}

/// Stats of the latest metrics record, one `key=value` per line.
pub(crate) fn dump() -> String {
    let latest = LATEST.lock().unwrap();
    let Some(timestamp) = latest.timestamp else {
        return "no metrics collected, records start 5s after System::start_logger if System::add_metrics was called\n"
            .to_owned();
    };
    let mut dump = format!("date={}\n", timestamp.to_rfc3339());
    for (key, value) in &latest.stats {
        write_str!(dump, "{key}={value}\n");
    }
    dump
}

pub(crate) struct MetricsCollector {
    cpu_stats: Option<CpuStats>,
    mem_stats: Option<MemoryStats>,
    runtime_stats: Option<RuntimeStats>,
    collectors: Vec<Collector>,
}

impl MetricsCollector {
    pub(crate) fn new() -> MetricsCollector {
        let now = Instant::now();
        let cpu_stats = if let Some(clock_ticks) = clock_ticks()
            && let Some(container_cpu_time) = container_cpu_time()
            && let Some(process_cpu_time) = process_cpu_time(clock_ticks)
            && let Some(cpu_max) = container_cpu_max()
        {
            Some(CpuStats {
                previous_wall_time: now,
                previous_container_cpu_time: container_cpu_time,
                previous_process_cpu_time: process_cpu_time,
                cpu_max,
                clock_ticks,
            })
        } else {
            None
        };

        let mem_stats = if let Some(page_size) = page_size()
            && let Some(max) = container_mem_max()
        {
            Some(MemoryStats { max, page_size })
        } else {
            None
        };

        let runtime_stats = Handle::try_current().ok().map(|handle| {
            let metrics = handle.metrics();
            RuntimeStats { previous_wall_time: now, previous_busy_time: runtime_busy_time(&metrics), metrics }
        });

        MetricsCollector { cpu_stats, mem_stats, runtime_stats, collectors: Vec::new() }
    }

    pub(crate) fn add(&mut self, collector: impl Fn(&mut Metrics) + Send + 'static) {
        self.collectors.push(Box::new(collector));
    }

    pub(crate) async fn start(mut self, shutdown_signal: CancellationToken, sender: UnboundedSender<Message>) {
        console!("start metrics collector");
        loop {
            tokio::select! {
                () = shutdown_signal.cancelled() => {
                    console!("metrics collector stopped");
                    return;
                }
                () = sleep(Duration::from_secs(5)) => {
                    let metrics = self.collect_metrics();
                    publish(&metrics);
                    let _result = sender.send(Message::Metrics(metrics.into()));
                }
            }
        }
    }

    fn collect_metrics(&mut self) -> Metrics {
        let timestamp = DateTime::now();
        let mut metrics = Metrics {
            id: id_generator::next_id(timestamp.unix_timestamp_millis()).as_str().to_owned(),
            timestamp,
            severity: Severity::Info,
            error: None,
            stats: Vec::new(),
            info: Vec::new(),
        };

        if let Some(cpu_stats) = &mut self.cpu_stats {
            collect_cpu_usage(&mut metrics, cpu_stats);
        }

        if let Some(mem_stats) = &self.mem_stats {
            collect_mem_usage(&mut metrics, mem_stats);
        }

        if let Some(runtime_stats) = &mut self.runtime_stats {
            collect_runtime_usage(&mut metrics, runtime_stats);
        }

        for collector in &self.collectors {
            collector(&mut metrics);
        }

        metrics
    }
}

struct CpuStats {
    previous_wall_time: Instant,
    previous_container_cpu_time: u64,
    previous_process_cpu_time: u64,
    cpu_max: f64,
    clock_ticks: u64,
}

impl CpuStats {
    fn usage(&self, wall_elapsed: u64, prev: u64, current: u64) -> f64 {
        let cpu_used = current.saturating_sub(prev) as f64 / wall_elapsed as f64;
        cpu_used / self.cpu_max
    }
}

struct RuntimeStats {
    metrics: RuntimeMetrics,
    previous_wall_time: Instant,
    previous_busy_time: Duration,
}

struct MemoryStats {
    max: u64,
    page_size: u64,
}

impl MemoryStats {
    fn usage(&self, used: u64) -> f64 {
        used as f64 / self.max as f64
    }
}

// collects cpu/memory usage in docker with cgroup v2, falls back to cgroup v1
fn collect_cpu_usage(metrics: &mut Metrics, cpu_stats: &mut CpuStats) {
    let now = Instant::now();
    let wall_elapsed = now.duration_since(cpu_stats.previous_wall_time).as_micros() as u64;
    if wall_elapsed == 0 {
        return;
    }
    let (Some(container_cpu_time), Some(process_cpu_time)) =
        (container_cpu_time(), process_cpu_time(cpu_stats.clock_ticks))
    else {
        return;
    };

    let container_usage = cpu_stats.usage(wall_elapsed, cpu_stats.previous_container_cpu_time, container_cpu_time);
    let process_usage = cpu_stats.usage(wall_elapsed, cpu_stats.previous_process_cpu_time, process_cpu_time);

    // update previous stats
    cpu_stats.previous_wall_time = now;
    cpu_stats.previous_container_cpu_time = container_cpu_time;
    cpu_stats.previous_process_cpu_time = process_cpu_time;

    metrics.add_stat("container_cpu_usage", (container_usage * 100.0).round() as u64);
    metrics.add_stat("process_cpu_usage", (process_usage * 100.0).round() as u64);

    if container_usage > 0.8 {
        metrics.update_error(
            Severity::Warn,
            error_code::HIGH_CPU_USAGE,
            format!("cpu usage is high, usage={:.2}%", container_usage * 100.0),
        );
        // pressure stall information is only exposed by cgroup v2
        metrics.add_info("cpu_pressure", fs::read_to_string("/sys/fs/cgroup/cpu.pressure").unwrap_or_default());
    }
}

// share of worker capacity spent polling tasks, 100% = every worker busy for the whole window. Busy time is
// published when a worker parks, so a long poll lands in the window it ends in, which can read over 100%
fn collect_runtime_usage(metrics: &mut Metrics, runtime_stats: &mut RuntimeStats) {
    let now = Instant::now();
    let busy_time = runtime_busy_time(&runtime_stats.metrics);
    let capacity =
        now.duration_since(runtime_stats.previous_wall_time).as_secs_f64() * runtime_stats.metrics.num_workers() as f64;
    if capacity == 0.0 {
        return;
    }
    let usage = busy_time.saturating_sub(runtime_stats.previous_busy_time).as_secs_f64() / capacity;

    runtime_stats.previous_wall_time = now;
    runtime_stats.previous_busy_time = busy_time;

    metrics.add_stat("runtime_busy_usage", (usage * 100.0).round() as u64);
}

fn runtime_busy_time(metrics: &RuntimeMetrics) -> Duration {
    (0..metrics.num_workers()).map(|worker| metrics.worker_total_busy_duration(worker)).sum()
}

fn collect_mem_usage(metrics: &mut Metrics, mem_stats: &MemoryStats) {
    metrics.add_stat("container_mem_max", mem_stats.max);

    if let Some(vm_rss) = process_vm_rss(mem_stats.page_size) {
        metrics.add_stat("process_vm_rss", vm_rss);
    }

    if let Some(container_mem_used) = container_mem_used() {
        metrics.add_stat("container_mem_used", container_mem_used);

        let mem_usage = mem_stats.usage(container_mem_used);
        if mem_usage > 0.8 {
            metrics.update_error(
                Severity::Warn,
                error_code::HIGH_MEM_USAGE,
                format!("memory usage is high, usage={:.2}%", mem_usage * 100.0),
            );
            metrics.add_info("proc_status", fs::read_to_string("/proc/self/status").unwrap_or_default());
            metrics.add_info(
                "memory_stat",
                fs::read_to_string("/sys/fs/cgroup/memory.stat")
                    .or_else(|_| fs::read_to_string("/sys/fs/cgroup/memory/memory.stat"))
                    .unwrap_or_default(),
            );
        }
    }
}

// resident set size (RSS) in bytes from /proc/self/statm
fn process_vm_rss(page_size: u64) -> Option<u64> {
    let content = fs::read_to_string("/proc/self/statm").ok()?;
    let resident = parse_u64(content.split_whitespace().nth(1)?).ok()?;
    Some(resident * page_size)
}

fn clock_ticks() -> Option<u64> {
    let clock_ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    (clock_ticks > 0).then_some(clock_ticks as u64)
}

// process cpu time (utime + stime) from /proc/self/stat, in microseconds
fn process_cpu_time(clock_ticks: u64) -> Option<u64> {
    let content = fs::read_to_string("/proc/self/stat").ok()?;
    // comm (field 2) The filename of the executable in parentheses, so split after the last ')'
    let mut fields = content.rsplit_once(')')?.1.split_whitespace();
    // after ')': index 0 = state (field 3); utime = field 14 -> nth(11), stime = next
    let user_time = parse_u64(fields.nth(11)?).ok()?;
    let sys_time = parse_u64(fields.next()?).ok()?;
    Some((user_time + sys_time) * 1_000_000 / clock_ticks)
}

#[cfg(test)]
mod tests {
    use crate::metrics::collector::MetricsCollector;
    use crate::metrics::collector::dump;
    use crate::metrics::collector::publish;

    #[test]
    fn dump_latest_record() {
        assert!(dump().starts_with("no metrics collected"), "dump={}", dump());

        let mut collector = MetricsCollector::new();
        collector.add(|metrics| metrics.add_stat("active_tests", 3));
        publish(&collector.collect_metrics());
        let dump = dump();
        assert!(dump.starts_with("date="), "dump={dump}");
        assert!(dump.contains("\nactive_tests=3\n"), "dump={dump}");
    }
}
