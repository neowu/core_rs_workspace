//! Load generator for memo/research/valkey_io_uring.md, one run prints one line:
//! `valkey_benchmark <url> <client> <connections> <max_in_flight> <callers> <rate, 0 is closed loop> <seconds>`.

#[cfg(target_os = "linux")]
#[tokio::main]
async fn main() {
    linux::run().await;
}

#[cfg(not(target_os = "linux"))]
fn main() {}

#[cfg(target_os = "linux")]
mod linux {
    use std::env;
    use std::mem;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use framework_valkey::Valkey;
    use framework_valkey::ValkeyConfig;
    use framework_valkey::pipelined::PipelinedConfig;
    use framework_valkey::pipelined::PipelinedValkey;
    use framework_valkey::pipelined::Transport;
    use tokio::task::JoinSet;
    use tokio::time::interval_at;
    use tokio::time::sleep_until;

    const KEY: &str = "valkey_benchmark:value";
    const WARM_UP: Duration = Duration::from_millis(500);

    enum Client {
        // the cost of the load generator itself
        None,
        Pool(Valkey),
        Pipelined(PipelinedValkey),
    }

    impl Client {
        fn new(name: &str, url: String, connections: usize, max_in_flight: usize) -> Client {
            let transport = match name {
                "none" => return Client::None,
                "pool" => {
                    return Client::Pool(Valkey::new(ValkeyConfig {
                        url,
                        pool_max_size: connections,
                        ..ValkeyConfig::default()
                    }));
                }
                "uring" => Transport::IoUring,
                "epoll" => Transport::Epoll,
                "tokio" => Transport::Tokio,
                _ => panic!("unknown client, name={name}"),
            };
            Client::Pipelined(PipelinedValkey::new(PipelinedConfig {
                url,
                connections,
                max_in_flight,
                transport,
                ..PipelinedConfig::default()
            }))
        }

        async fn get(&self) {
            let value = match self {
                Client::None => return,
                Client::Pool(valkey) => valkey.get(KEY).await,
                Client::Pipelined(valkey) => valkey.get(KEY).await,
            };
            assert_eq!(value.expect("get").expect("value is set").len(), 100);
        }
    }

    struct Usage {
        time: Instant,
        user: f64,
        system: f64,
        switches: f64,
    }

    #[expect(clippy::print_stdout, reason = "the result of a run")]
    pub(crate) async fn run() {
        let args: Vec<String> = env::args().skip(1).collect();
        let [url, name, connections, max_in_flight, callers, rate, seconds] = args.as_slice() else {
            panic!("expected 7 arguments");
        };
        let number = |text: &String| text.parse::<usize>().expect("number");
        let (callers, rate) = (number(callers), number(rate));

        let setup = Valkey::new(ValkeyConfig { url: url.clone(), ..ValkeyConfig::default() });
        setup.set(KEY, &[b'x'; 100], None).await.expect("set");
        drop(setup);
        let client = Arc::new(Client::new(name, url.clone(), number(connections), number(max_in_flight)));

        let start = Instant::now() + WARM_UP;
        let end = start + Duration::from_secs(number(seconds) as u64);
        let mut tasks = JoinSet::new();
        for caller in 0..callers {
            tasks.spawn(call(Arc::clone(&client), caller, callers, rate, start, end));
        }
        sleep_until(start.into()).await;
        let before = usage();
        sleep_until(end.into()).await;
        let after = usage();
        let mut latencies = tasks.join_all().await.concat();
        latencies.sort_unstable();

        let count = latencies.len() as f64;
        let percentile = |percent: f64| latencies[((count - 1.0) * percent / 100.0) as usize] as f64 / 1000.0;
        println!(
            "client={name} connections={connections} max_in_flight={max_in_flight} callers={callers} rate={rate} \
             rps={:.0} p50_us={:.0} p99_us={:.0} p999_us={:.0} user_us={:.2} sys_us={:.2} switches={:.3}",
            count / (after.time - before.time).as_secs_f64(),
            percentile(50.0),
            percentile(99.0),
            percentile(99.9),
            (after.user - before.user) / count,
            (after.system - before.system) / count,
            (after.switches - before.switches) / count,
        );
    }

    // nanoseconds of every call that started after the warm up
    async fn call(
        client: Arc<Client>,
        caller: usize,
        callers: usize,
        rate: usize,
        start: Instant,
        end: Instant,
    ) -> Vec<u64> {
        let mut latencies = Vec::with_capacity(1 << 16);
        let mut ticks = (rate > 0).then(|| {
            let period = Duration::from_secs_f64(callers as f64 / rate as f64);
            interval_at((Instant::now() + period.mul_f64(caller as f64 / callers as f64)).into(), period)
        });
        loop {
            if let Some(ticks) = &mut ticks {
                ticks.tick().await;
            }
            let call_start = Instant::now();
            if call_start >= end {
                return latencies;
            }
            client.get().await;
            if call_start >= start {
                latencies.push(call_start.elapsed().as_nanos() as u64);
            }
        }
    }

    fn usage() -> Usage {
        // SAFETY: rusage is plain numbers, zero is valid, and it is writable for the call
        let usage = unsafe {
            let mut usage: libc::rusage = mem::zeroed();
            assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut usage), 0);
            usage
        };
        let micros = |time: libc::timeval| time.tv_sec as f64 * 1_000_000.0 + time.tv_usec as f64;
        Usage {
            time: Instant::now(),
            user: micros(usage.ru_utime),
            system: micros(usage.ru_stime),
            switches: (usage.ru_nvcsw + usage.ru_nivcsw) as f64,
        }
    }
}
