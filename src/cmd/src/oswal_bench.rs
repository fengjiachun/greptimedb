// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Benchmark-only driver, never merged. With `OSWAL_BENCH_RUNS` set the process first runs that
//! list of loads, each against a fresh child server on its own prefix, prints one JSON line per
//! load and then becomes the server its command line asks for.
//!
//! A run is `wal:data:regions:batch:clients:rows[:kill_ms]`, such as
//! `D:english:8:1000:256:1200000`; runs are separated by commas. `wal` is `R` (Raft Engine with
//! `sync_write`) or `D` (object store, durable). With `kill_ms` the server is killed that long
//! after the load starts, restarted, and every acknowledged request is looked up.
//!
//! `s<seconds>` in place of `kill_ms` loads for that long. Two fields may follow it: `w<setting>`
//! is how a `D` server seals batches early, `none`, a `durable_batch_wait` such as `6250us` (the
//! default), `a` and a wait such as `a6250us` for that wait with `durable_batch_wait_adaptive`, or
//! `o` and a `durable_max_objects_per_second` such as `o160`; `q<N>` sends N requests
//! a second over the connections of all clients, whether or not earlier ones are answered;
//! `c<N>` holds the clients to N requests a second between them: a client sends its next request
//! once the last is answered and the request is due, so they fall behind when the answers are
//! slow; `k<from>-<to>`, with `c`, lifts that limit from second `from` to second `to`.

use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use api::v1::column_data_type_extension::TypeExt;
use api::v1::greptime_request::Request;
use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnDataTypeExtension, ColumnSchema, GreptimeRequest, GreptimeResponse,
    JsonNativeTypeExtension, JsonObject, JsonValue, RequestHeader, Row, RowInsertRequest,
    RowInsertRequests, Rows, SemanticType, Value, json_object, json_value,
};
use bytes::{BufMut, Bytes};
use prost::Message;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use serde_json::json;
use tokio::task::JoinSet;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::transport::Endpoint;

const HTTP: &str = "127.0.0.1:5000";
const GRPC: &str = "127.0.0.1:5001";
const T0: i64 = 1_783_641_600_000;
const WINDOW: i64 = 3_600_000;
const SERIES: usize = 20_000;
/// An open loop sheds the requests that are due while this many are in flight.
const MAX_IN_FLIGHT: usize = 8192;

/// Runs before anything else in `main`, while the process has one thread.
pub fn hook() {
    if let Ok(runs) = std::env::var("OSWAL_BENCH_RUNS") {
        // The AWS harness wants a healthy server within five minutes. In the background mode this
        // process is that server and stays idle, and a child does the runs.
        let background = std::env::var("OSWAL_BENCH_BACKGROUND").is_ok();
        let worker = std::env::var("OSWAL_BENCH_WORKER").is_ok();
        if background && !worker {
            if std::env::args().nth(1).as_deref() == Some("standalone") {
                Command::new(std::env::current_exe().unwrap())
                    .args(std::env::args_os().skip(1))
                    .env("OSWAL_BENCH_WORKER", "1")
                    .stdin(Stdio::null())
                    .spawn()
                    .unwrap();
                pin("OSWAL_BENCH_LOAD_CPUS");
            }
            return;
        }
        pin("OSWAL_BENCH_LOAD_CPUS");
        // SAFETY: no other thread exists yet.
        unsafe { std::env::remove_var("OSWAL_BENCH_RUNS") };
        if std::env::var("OSWAL_BENCH_NET").is_ok() {
            println!("OSWAL_BENCH_NET {}", network());
        }
        for (index, run) in runs.split(',').enumerate() {
            let result = Run::parse(run).execute(index);
            println!("OSWAL_BENCH_RESULT {result}");
        }
        if worker {
            println!("OSWAL_BENCH_DONE");
            std::process::exit(0);
        }
        let error = std::os::unix::process::CommandExt::exec(
            Command::new(std::env::current_exe().unwrap()).args(std::env::args_os().skip(1)),
        );
        panic!("cannot become the server: {error}");
    }
    pin("OSWAL_BENCH_CPUS");
}

/// Does this machine reach the internet with a public address of its own, or through a NAT gateway
/// that charges for every byte? Prints no address. A gateway replaces the source port, which a STUN
/// server reports back; the one-to-one translation of a public address keeps it.
fn network() -> serde_json::Value {
    let curl = |args: &[&str]| {
        let out = Command::new("curl")
            .args(["-fsS", "--max-time", "4"])
            .args(args)
            .output();
        let out = String::from_utf8(out.unwrap().stdout).unwrap();
        (!out.trim().is_empty()).then(|| out.trim().to_string())
    };
    let imds = "http://169.254.169.254/latest";
    let ttl = "X-aws-ec2-metadata-token-ttl-seconds: 60";
    let token = curl(&["-X", "PUT", "-H", ttl, &format!("{imds}/api/token")]);
    let own = token.as_ref().and_then(|token| {
        let token = format!("X-aws-ec2-metadata-token: {token}");
        curl(&["-H", &token, &format!("{imds}/meta-data/public-ipv4")])
    });
    let seen = curl(&["https://checkip.amazonaws.com"]);
    let ports: Vec<Option<bool>> = (0..3).map(|_| same_port()).collect();
    json!({
        "metadata": token.is_some(), "has_public_address": own.is_some(),
        "leaves_with_it": own.is_some() && own == seen, "keeps_source_port": ports,
    })
}

fn same_port() -> Option<bool> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.set_read_timeout(Some(Duration::from_secs(3))).ok()?;
    let mut request = [0u8; 20];
    request[1] = 1;
    request[4..8].copy_from_slice(&0x2112_a442u32.to_be_bytes());
    rand::rng().fill(&mut request[8..]);
    socket.send_to(&request, "stun.l.google.com:19302").ok()?;
    let mut reply = [0u8; 512];
    let n = socket.recv(&mut reply).ok()?;
    let mut at = 20;
    while at + 8 <= n {
        let field = |i: usize| u16::from_be_bytes([reply[i], reply[i + 1]]);
        if field(at) == 0x20 {
            return Some(field(at + 6) ^ 0x2112 == socket.local_addr().ok()?.port());
        }
        at += 4 + (field(at + 2) as usize).next_multiple_of(4);
    }
    None
}

/// `0-3,24-27` pins the process, so thread counts follow the pinned CPUs.
fn cpus(variable: &str) -> Vec<usize> {
    let Ok(list) = std::env::var(variable) else {
        return vec![];
    };
    list.split(',')
        .flat_map(|range| {
            let (first, last) = range.split_once('-').unwrap_or((range, range));
            first.parse::<usize>().unwrap()..=last.parse().unwrap()
        })
        .collect()
}

fn pin(variable: &str) {
    let list = cpus(variable);
    #[cfg(target_os = "linux")]
    if !list.is_empty() {
        let mut set = nix::sched::CpuSet::new();
        list.iter().for_each(|cpu| set.set(*cpu).unwrap());
        nix::sched::sched_setaffinity(nix::unistd::Pid::from_raw(0), &set).unwrap();
        println!("{variable}: {} CPUs", num_cpus::get());
    }
    let _ = list;
}

struct Run {
    text: String,
    durable: bool,
    data: String,
    regions: usize,
    batch: usize,
    clients: usize,
    rows: usize,
    kill: Option<Duration>,
    /// Loads for this long and goes round the frames again and again, with new timestamps.
    sustain: Option<Duration>,
    early_seal: String,
    /// Requests a second of an open loop.
    rate: Option<u32>,
    /// Requests a second the clients of a closed loop send at most between them.
    pace: Option<u32>,
    /// From when to when the pace does not apply.
    peak: Option<(Duration, Duration)>,
}

struct Reply {
    frame: usize,
    /// When the request was sent, or due in an open loop.
    start: Duration,
    end: Duration,
}

impl Run {
    fn parse(text: &str) -> Self {
        let f: Vec<_> = text.split(':').collect();
        let n = |i: usize| f[i].parse::<usize>().unwrap();
        assert!(["R", "D"].contains(&f[0]) && ["original", "english", "metric"].contains(&f[1]));
        let mut run = Run {
            text: text.to_string(),
            durable: f[0] == "D",
            data: f[1].to_string(),
            regions: n(2),
            batch: n(3),
            clients: n(4),
            rows: n(5),
            kill: (f.len() > 6 && !f[6].starts_with('s'))
                .then(|| Duration::from_millis(n(6) as u64)),
            sustain: f
                .get(6)
                .and_then(|t| t.strip_prefix('s'))
                .map(|t| Duration::from_secs(t.parse().unwrap())),
            early_seal: "6250us".to_string(),
            rate: None,
            pace: None,
            peak: None,
        };
        for field in f.iter().skip(7) {
            assert!(run.sustain.is_some(), "{text}: {field} needs s<seconds>");
            match field.split_at(1) {
                ("w", setting) if run.durable => run.early_seal = setting.to_string(),
                ("q", rate) => run.rate = Some(rate.parse().unwrap()),
                ("c", pace) => run.pace = Some(pace.parse().unwrap()),
                ("k", peak) => {
                    let (from, to) = peak.split_once('-').unwrap();
                    let seconds = |t: &str| Duration::from_secs(t.parse().unwrap());
                    run.peak = Some((seconds(from), seconds(to)));
                }
                _ => panic!("{text}: unknown field {field}"),
            }
        }
        assert_ne!(run.rate, Some(0));
        assert!(run.pace.is_none() || run.rate.is_none(), "{text}: c or q");
        assert!(
            run.peak.is_none() || run.pace.is_some(),
            "{text}: k needs c"
        );
        run
    }

    fn execute(&self, index: usize) -> serde_json::Value {
        let threads = std::thread::available_parallelism().unwrap().get();
        let begun = Instant::now();
        let frames = Arc::new(generate(self, threads));
        let spots = Arc::new(match self.sustain {
            Some(_) => spots(&frames, threads),
            None => vec![],
        });
        let generated = begun.elapsed();
        let bytes: usize = frames.iter().map(Bytes::len).sum();
        let home = std::env::temp_dir().join(format!("oswal-bench-{}-{index}", std::process::id()));
        let mut server = Server::start(self, index, &home);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .unwrap();
        let mut result = runtime.block_on(async {
            sql(&self.ddl()).await;
            let (cpu, host) = (server.cpu(), host_cpu());
            let samples = Arc::new(AtomicBool::new(true));
            let sampler = tokio::spawn(sample(samples.clone()));
            let wall = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            if let Some(time) = self.sustain {
                let mut out = self.sustained(&frames, &spots, time, &server).await;
                samples.store(false, Ordering::Relaxed);
                out["samples"] = json!(sampler.await.unwrap());
                out["start_ms"] = wall.into();
                out["server_cpu_s"] = (server.cpu() - cpu).into();
                out["server_rss_mib"] = server.peak_rss_mib().into();
                let host_end = host_cpu();
                out["server_cpus_busy"] = share(&host, &host_end, &cpus("OSWAL_BENCH_CPUS")).into();
                out["load_cpus_busy"] =
                    share(&host, &host_end, &cpus("OSWAL_BENCH_LOAD_CPUS")).into();
                out["generate_s"] = generated.as_secs_f64().into();
                out["metrics"] = metrics().await.into();
                let rows = count("SELECT count(*) FROM bench").await[0][0];
                assert_eq!(rows as u64, out["rows"].as_u64().unwrap());
                return out;
            }
            let load = tokio::spawn(load(frames.clone(), self.clients, self.kill.is_some()));
            if let Some(kill) = self.kill {
                tokio::time::sleep(kill).await;
                server.kill();
            }
            let (replies, failed, seconds) = load.await.unwrap();
            samples.store(false, Ordering::Relaxed);
            let sampled = sampler.await.unwrap();
            let host_end = host_cpu();
            let mut latencies: Vec<_> = replies.iter().map(|r| r.end - r.start).collect();
            latencies.sort_unstable();
            let quantile = |q: f64| match latencies.len() {
                0 => 0.0,
                n => latencies[((n - 1) as f64 * q) as usize].as_secs_f64() * 1e3,
            };
            // Requests a client had in flight, averaged over the load: below 1 the client idled.
            let busy: f64 = replies
                .iter()
                .map(|r| (r.end - r.start).as_secs_f64())
                .sum();
            let rows = replies.len() * self.batch;
            let mut out = json!({
                "run": self.text, "start_ms": wall, "rows": rows, "failed": failed,
                "seconds": seconds, "rows_s": rows as f64 / seconds,
                "p50_ms": quantile(0.5), "p99_ms": quantile(0.99),
                "occupancy": busy / seconds / self.clients as f64,
                "wire_bytes_row": bytes as f64 / self.rows as f64,
                "generate_s": generated.as_secs_f64(),
                "server_cpu_s": server.cpu() - cpu,
                "server_rss_mib": server.peak_rss_mib(),
                "server_cpus_busy": share(&host, &host_end, &cpus("OSWAL_BENCH_CPUS")),
                "load_cpus_busy": share(&host, &host_end, &cpus("OSWAL_BENCH_LOAD_CPUS")),
                "samples": sampled,
            });
            if self.kill.is_none() {
                assert_eq!(failed, 0, "{}: failed requests", self.text);
                out["metrics"] = metrics().await.into();
                assert_eq!(count("SELECT count(*) FROM bench").await[0][0], rows as i64);
            } else {
                server = Server::start(self, index, &home);
                out["check"] = self.check(&replies).await;
            }
            out
        });
        server.kill();
        let _ = std::fs::remove_dir_all(&home);
        if let Some(wal) = wal_dir(index) {
            let _ = std::fs::remove_dir_all(wal);
        }
        result["wal"] = if self.durable { "D" } else { "R" }.into();
        if self.durable {
            result["early_seal"] = self.early_seal.as_str().into();
        }
        result
    }

    /// Closed loop, or an open one with a rate, for `time`, then a flush of everything that is
    /// left in memory. A rejected request is sent again after 100 ms.
    async fn sustained(
        &self,
        frames: &Arc<Vec<Bytes>>,
        spots: &Arc<Vec<Vec<(u32, i64)>>>,
        time: Duration,
        server: &Server,
    ) -> serde_json::Value {
        let next = Arc::new(AtomicUsize::new(0));
        let mut channels = Vec::with_capacity(self.clients);
        for _ in 0..self.clients {
            let endpoint = Endpoint::from_static("http://127.0.0.1:5001");
            channels.push(endpoint.connect().await.unwrap());
        }
        let regions = if self.data == "metric" {
            0
        } else {
            self.regions as i64
        };
        let request = {
            let (frames, spots) = (frames.clone(), spots.clone());
            move |n: usize| {
                let (cycle, frame) = (n / frames.len(), n % frames.len());
                shifted(&frames[frame], &spots[frame], cycle as i64, regions)
            }
        };
        let (begun, cpu) = (Instant::now(), server.cpu());
        let mut tasks = JoinSet::new();
        let (mut replies, mut rejected, mut shed) = (vec![], vec![], 0);
        let mut collect = |(r, f): (Vec<Reply>, Vec<u64>)| {
            replies.extend(r);
            rejected.extend(f);
        };
        if let Some(rate) = self.rate {
            for k in 0u64.. {
                let due = Duration::from_secs_f64(k as f64 / rate as f64);
                if due >= time {
                    break;
                }
                tokio::time::sleep_until((begun + due).into()).await;
                while let Some(done) = tasks.try_join_next() {
                    collect(done.unwrap());
                }
                if tasks.len() >= MAX_IN_FLIGHT {
                    shed += 1;
                    continue;
                }
                let n = next.fetch_add(1, Ordering::Relaxed);
                let mut grpc = tonic::client::Grpc::new(channels[n % channels.len()].clone());
                let request = request.clone();
                tasks.spawn(async move {
                    let mut rejected = vec![];
                    let end = deliver(&mut grpc, n, request(n), begun, time, &mut rejected).await;
                    let reply = end.map(|end| Reply {
                        frame: n,
                        start: due,
                        end,
                    });
                    (reply.into_iter().collect(), rejected)
                });
            }
        } else {
            let pace = self.pace.map(|rate| Pace {
                rate: rate as f64,
                lifted: self.peak.unwrap_or_default(),
                tickets: Arc::new(AtomicUsize::new(0)),
            });
            for channel in channels {
                let (request, next, pace) = (request.clone(), next.clone(), pace.clone());
                tasks.spawn(closed_loop(channel, request, next, pace, begun, time));
            }
        }
        while let Some(done) = tasks.join_next().await {
            collect(done.unwrap());
        }
        let seconds = begun.elapsed().as_secs_f64();
        let load_cpu = server.cpu() - cpu;
        sql("ADMIN flush_table('bench')").await;
        let drained = begun.elapsed().as_secs_f64();
        let drained_cpu = server.cpu() - cpu;
        let mut per_second = vec![0u64; seconds as usize + 1];
        let mut rejected_per_second = vec![0u64; seconds as usize + 1];
        for r in &replies {
            per_second[r.end.as_secs() as usize] += self.batch as u64;
        }
        for second in &rejected {
            rejected_per_second[*second as usize] += 1;
        }
        let half = time / 3;
        let late = replies.iter().filter(|r| r.start >= half);
        let mut latencies: Vec<_> = late.map(|r| r.end - r.start).collect();
        latencies.sort_unstable();
        let quantile = |q: f64| match latencies.len() {
            0 => 0.0,
            n => latencies[((n - 1) as f64 * q) as usize].as_secs_f64() * 1e3,
        };
        let rows = replies.len() * self.batch;
        let sent = next.load(Ordering::Relaxed);
        let mut out = json!({
            "run": self.text, "rows": rows, "seconds": seconds, "drained_s": drained,
            "rows_s": rows as f64 / seconds, "drained_rows_s": rows as f64 / drained,
            "rejected": rejected.len(), "per_second": per_second,
            "rejected_per_second": rejected_per_second, "cycles": sent / frames.len(),
            "p50_ms": quantile(0.5), "p99_ms": quantile(0.99),
            "load_cpu_s": load_cpu, "drained_cpu_s": drained_cpu,
        });
        if let Some(pace) = self.pace {
            out["paced_rps"] = pace.into();
        }
        if let Some(rate) = self.rate {
            out["offered_rps"] = rate.into();
            out["sent"] = sent.into();
            out["shed"] = shed.into();
            out["p90_ms"] = quantile(0.9).into();
            out["max_ms"] = quantile(1.0).into();
        }
        out
    }

    /// Every acknowledged request must be back with all its rows once.
    async fn check(&self, replies: &[Reply]) -> serde_json::Value {
        let sql = format!(
            "SELECT seq_no / {0} AS f, count(*), count(DISTINCT seq_no), min(seq_no) FROM bench GROUP BY f",
            self.batch
        );
        let found: HashMap<i64, [i64; 3]> = count(&sql)
            .await
            .into_iter()
            .map(|row| (row[0], [row[1], row[2], row[3]]))
            .collect();
        let batch = self.batch as i64;
        let lost = replies
            .iter()
            .filter(|r| {
                found.get(&(r.frame as i64)) != Some(&[batch, batch, r.frame as i64 * batch])
            })
            .count();
        json!({"acknowledged": replies.len(), "lost": lost, "found": found.len()})
    }

    fn ddl(&self) -> String {
        if self.data == "metric" {
            let partitions = if self.regions == 1 {
                String::new()
            } else {
                assert_eq!(self.regions, 8);
                let middle: Vec<_> = (1..7)
                    .map(|i| format!("`source` >= '{i}' AND `source` < '{}'", i + 1))
                    .collect();
                format!(
                    "PARTITION ON COLUMNS (`source`) (`source` < '1', {}, `source` >= '7')",
                    middle.join(", ")
                )
            };
            return format!(
                "CREATE TABLE bench (ts TIMESTAMP(3) TIME INDEX, `source` STRING, seq_no BIGINT, \
                 reading DOUBLE, PRIMARY KEY(`source`)) {partitions} WITH ('append_mode' = 'true')"
            );
        }
        let partitions = if self.regions == 1 {
            String::new()
        } else {
            let bound = |i: usize| T0 + WINDOW * i as i64 / self.regions as i64;
            let mut ranges = vec![format!("`event_time` < {}", bound(1))];
            ranges.extend((1..self.regions - 1).map(|i| {
                format!(
                    "`event_time` >= {} AND `event_time` < {}",
                    bound(i),
                    bound(i + 1)
                )
            }));
            ranges.push(format!("`event_time` >= {}", bound(self.regions - 1)));
            format!(
                "PARTITION ON COLUMNS (`event_time`) ({})",
                ranges.join(", ")
            )
        };
        let text = "STRING NULL FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', \
                    case_sensitive = 'false', granularity = '10240', false_positive_rate = '0.01')";
        let columns: Vec<_> = AGENT_COLUMNS
            .iter()
            .map(|(name, kind, _)| {
                let kind = if *kind == "TEXT" { text } else { kind };
                format!("`{name}` {kind}")
            })
            .collect();
        format!(
            "CREATE TABLE bench ({}, TIME INDEX (`event_time`), \
             PRIMARY KEY (`tenant`, `app`, `environment`)) {partitions} ENGINE=mito \
             WITH(append_mode = 'true', 'compaction.type' = 'twcs', \
             'compaction.twcs.time_window' = '2h')",
            columns.join(", ")
        )
    }
}

fn wal_dir(index: usize) -> Option<String> {
    let dir = std::env::var("GREPTIMEDB_STANDALONE__WAL__DIR").ok()?;
    Some(format!("{dir}/run-{index}"))
}

struct Server(Child);

impl Server {
    fn start(run: &Run, index: usize, home: &std::path::Path) -> Self {
        const PREFIX: &str = "GREPTIMEDB_STANDALONE__";
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["standalone", "start", "--http-addr", HTTP])
            .args(["--grpc-bind-addr", GRPC]);
        for (name, _) in
            std::env::vars().filter(|(n, _)| n.starts_with("GREPTIMEDB_STANDALONE__WAL__"))
        {
            command.env_remove(name);
        }
        let root = std::env::var(format!("{PREFIX}STORAGE__ROOT")).unwrap_or_default();
        let mut set = |name: &str, value: String| {
            command.env(format!("{PREFIX}{name}"), value);
        };
        set("STORAGE__ROOT", format!("{root}/run-{index}"));
        set("STORAGE__DATA_HOME", home.display().to_string());
        set("MYSQL__ENABLE", "false".into());
        set("POSTGRES__ENABLE", "false".into());
        if run.durable {
            set("WAL__PROVIDER", "experimental_object_store".into());
            set("WAL__ACK_MODE", "durable".into());
            match run.early_seal.split_at(1) {
                ("o", objects) => set("WAL__DURABLE_MAX_OBJECTS_PER_SECOND", objects.into()),
                ("a", wait) => {
                    set("WAL__DURABLE_BATCH_WAIT", wait.into());
                    set("WAL__DURABLE_BATCH_WAIT_ADAPTIVE", "true".into());
                }
                _ if run.early_seal == "none" => {}
                _ => set("WAL__DURABLE_BATCH_WAIT", run.early_seal.clone()),
            }
        } else {
            set("WAL__PROVIDER", "raft_engine".into());
            set("WAL__SYNC_WRITE", "true".into());
            set("WAL__DIR", wal_dir(index).unwrap());
        }
        let server = Server(command.stdin(Stdio::null()).spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(120);
        let health = || {
            Command::new("curl")
                .args(["-fsS", "--max-time", "2", "-o", "/dev/null"])
                .arg(format!("http://{HTTP}/health"))
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        };
        while !health() {
            assert!(
                Instant::now() < deadline,
                "{}: server not healthy",
                run.text
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        server
    }

    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }

    /// Seconds of user and system time.
    fn cpu(&self) -> f64 {
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{}/stat", self.0.id())) else {
            let times = Command::new("ps")
                .args(["-o", "time=", "-p", &self.0.id().to_string()])
                .output()
                .unwrap();
            let times = String::from_utf8(times.stdout).unwrap();
            let parts = times.trim().split(':');
            return parts.fold(0.0, |sum, part| sum * 60.0 + part.parse::<f64>().unwrap());
        };
        let fields: Vec<_> = stat[stat.rfind(')').unwrap()..].split(' ').collect();
        (fields[12].parse::<f64>().unwrap() + fields[13].parse::<f64>().unwrap()) / 100.0
    }

    fn peak_rss_mib(&self) -> f64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.0.id()));
        let line = status.unwrap_or_default();
        let peak = line.lines().find_map(|l| l.strip_prefix("VmHWM:"));
        let kib = peak.and_then(|l| l.trim().trim_end_matches(" kB").parse::<f64>().ok());
        kib.unwrap_or_default() / 1024.0
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Busy and total jiffies per CPU.
fn host_cpu() -> Vec<(u64, u64)> {
    let stat = std::fs::read_to_string("/proc/stat").unwrap_or_default();
    stat.lines()
        .filter(|l| l.starts_with("cpu") && !l.starts_with("cpu "))
        .map(|l| {
            let v: Vec<u64> = l
                .split_whitespace()
                .skip(1)
                .take(8)
                .map(|x| x.parse().unwrap())
                .collect();
            let total: u64 = v.iter().sum();
            (total - v[3] - v[4], total)
        })
        .collect()
}

fn share(before: &[(u64, u64)], after: &[(u64, u64)], cpus: &[usize]) -> f64 {
    let (mut busy, mut total) = (0, 0);
    for cpu in cpus.iter().filter(|cpu| **cpu < before.len()) {
        busy += after[*cpu].0 - before[*cpu].0;
        total += after[*cpu].1 - before[*cpu].1;
    }
    busy as f64 / (total as f64).max(1.0)
}

/// Sends requests that are encoded already.
#[derive(Clone, Default)]
struct RawCodec;

impl Codec for RawCodec {
    type Encode = Bytes;
    type Decode = GreptimeResponse;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        RawCodec
    }

    fn decoder(&mut self) -> Self {
        RawCodec
    }
}

impl Encoder for RawCodec {
    type Item = Bytes;
    type Error = tonic::Status;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), tonic::Status> {
        dst.reserve(item.len());
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawCodec {
    type Item = GreptimeResponse;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        src: &mut DecodeBuf<'_>,
    ) -> Result<Option<GreptimeResponse>, tonic::Status> {
        GreptimeResponse::decode(src)
            .map(Some)
            .map_err(|e| tonic::Status::internal(e.to_string()))
    }
}

/// Where the timestamp of every row is in every frame, and its value.
fn spots(frames: &[Bytes], threads: usize) -> Vec<Vec<(u32, i64)>> {
    let mut all = vec![vec![]; frames.len()];
    let part = frames.len().div_ceil(threads);
    std::thread::scope(|scope| {
        for (frames, all) in frames.chunks(part).zip(all.chunks_mut(part)) {
            scope.spawn(move || {
                for (frame, spots) in frames.iter().zip(all) {
                    let mut from = 0;
                    for ts in timestamps(frame) {
                        // The first value of a row: the field of the timestamp, then the timestamp.
                        let mut needle = Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(ts)),
                        }
                        .encode_to_vec();
                        needle.insert(0, needle.len() as u8);
                        from += frame[from..]
                            .windows(needle.len())
                            .position(|w| w == needle)
                            .unwrap()
                            + needle.len();
                        spots.push(((from - 6) as u32, ts));
                    }
                    for cycle in [1, 7] {
                        let moved: Vec<_> =
                            spots.iter().map(|(_, ts)| shift(*ts, cycle, 8)).collect();
                        assert_eq!(timestamps(&shifted(frame, spots, cycle, 8)), moved);
                    }
                }
            });
        }
    });
    all
}

fn timestamps(frame: &[u8]) -> Vec<i64> {
    let Some(Request::RowInserts(inserts)) = GreptimeRequest::decode(frame).unwrap().request else {
        unreachable!()
    };
    let rows = &inserts.inserts[0].rows.as_ref().unwrap().rows;
    rows.iter()
        .map(|row| match row.values[0].value_data {
            Some(ValueData::TimestampMillisecondValue(ts)) => ts,
            _ => unreachable!(),
        })
        .collect()
}

/// The time of a row in a later round over the frames. A row of the agent table moves inside its
/// region (`regions` splits the hour), so batches spread over the regions as before and equal
/// texts do not become neighbours. A metric (0) moves on by less than a scrape interval.
fn shift(ts: i64, cycle: i64, regions: i64) -> i64 {
    if regions == 0 {
        return ts + cycle * 397;
    }
    let width = WINDOW / regions;
    let start = T0 + (ts - T0) / width * width;
    start + (ts - start + cycle * (width / 1000 * 618 + 1)) % width
}

fn shifted(frame: &Bytes, spots: &[(u32, i64)], cycle: i64, regions: i64) -> Bytes {
    if cycle == 0 {
        return frame.clone();
    }
    let mut bytes = frame.to_vec();
    for (at, ts) in spots {
        // Times of this century take six bytes.
        let mut left = shift(*ts, cycle, regions) as u64;
        for byte in &mut bytes[*at as usize..*at as usize + 6] {
            *byte = left as u8 & 0x7f | 0x80;
            left >>= 7;
        }
        bytes[*at as usize + 5] &= 0x7f;
        debug_assert_eq!(left, 0);
    }
    bytes.into()
}

/// Every client has its own connection and sends the next frame once the last one is acknowledged.
async fn load(frames: Arc<Vec<Bytes>>, clients: usize, may_fail: bool) -> (Vec<Reply>, usize, f64) {
    let mut channels = Vec::with_capacity(clients);
    for _ in 0..clients {
        channels.push(
            Endpoint::from_static("http://127.0.0.1:5001")
                .connect()
                .await
                .unwrap(),
        );
    }
    let next = Arc::new(AtomicUsize::new(0));
    let begun = Instant::now();
    let tasks: Vec<_> = channels
        .into_iter()
        .map(|channel| {
            let (frames, next) = (frames.clone(), next.clone());
            tokio::spawn(async move {
                let mut grpc = tonic::client::Grpc::new(channel);
                let (mut replies, mut failed) = (vec![], 0);
                loop {
                    let frame = next.fetch_add(1, Ordering::Relaxed);
                    let Some(bytes) = frames.get(frame) else {
                        break;
                    };
                    let start = begun.elapsed();
                    let outcome = send(&mut grpc, bytes.clone()).await;
                    let end = begun.elapsed();
                    match outcome {
                        Ok(()) => replies.push(Reply { frame, start, end }),
                        Err(e) => {
                            assert!(may_fail, "request {frame}: {e}");
                            failed += 1;
                            break;
                        }
                    }
                }
                (replies, failed)
            })
        })
        .collect();
    let (mut replies, mut failed) = (vec![], 0);
    for task in tasks {
        let (r, f) = task.await.unwrap();
        replies.extend(r);
        failed += f;
    }
    let seconds = begun.elapsed().as_secs_f64();
    (replies, failed, seconds)
}

/// A limit on the requests a second that the clients of a closed loop send between them.
#[derive(Clone)]
struct Pace {
    rate: f64,
    /// From when to when the limit does not apply.
    lifted: (Duration, Duration),
    /// Requests sent under the limit: number `k` is due `k / rate` seconds after the start.
    tickets: Arc<AtomicUsize>,
}

/// One client that sends its next request once the last is answered, and with `pace` not before
/// the request is due, until `time` after `begun`.
async fn closed_loop(
    channel: tonic::transport::Channel,
    request: impl Fn(usize) -> Bytes + Send + 'static,
    next: Arc<AtomicUsize>,
    pace: Option<Pace>,
    begun: Instant,
    time: Duration,
) -> (Vec<Reply>, Vec<u64>) {
    let mut grpc = tonic::client::Grpc::new(channel);
    let (mut replies, mut rejected) = (vec![], vec![]);
    while begun.elapsed() < time {
        let now = begun.elapsed();
        if let Some(pace) = &pace
            && !(pace.lifted.0 <= now && now < pace.lifted.1)
        {
            // What was due while the limit was lifted is not owed afterwards.
            if now >= pace.lifted.1 {
                let passed = (pace.lifted.1.as_secs_f64() * pace.rate) as usize;
                pace.tickets.fetch_max(passed, Ordering::Relaxed);
            }
            let ticket = pace.tickets.fetch_add(1, Ordering::Relaxed);
            let due = Duration::from_secs_f64(ticket as f64 / pace.rate);
            if due >= time {
                break;
            }
            tokio::time::sleep_until((begun + due).into()).await;
        }
        let n = next.fetch_add(1, Ordering::Relaxed);
        let bytes = request(n);
        let start = begun.elapsed();
        let Some(end) = deliver(&mut grpc, n, bytes, begun, time, &mut rejected).await else {
            break;
        };
        replies.push(Reply {
            frame: n,
            start,
            end,
        });
    }
    (replies, rejected)
}

/// Sends request `n` of a sustained run and returns when it was answered. A request that is refused
/// past the end is given up, it wrote nothing.
async fn deliver(
    grpc: &mut tonic::client::Grpc<tonic::transport::Channel>,
    n: usize,
    bytes: Bytes,
    begun: Instant,
    time: Duration,
    rejected: &mut Vec<u64>,
) -> Option<Duration> {
    while let Err(e) = send(grpc, bytes.clone()).await {
        assert!(e.contains("write buffer is full"), "request {n}: {e}");
        rejected.push(begun.elapsed().as_secs());
        if begun.elapsed() >= time {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Some(begun.elapsed())
}

async fn send(
    grpc: &mut tonic::client::Grpc<tonic::transport::Channel>,
    bytes: Bytes,
) -> Result<(), String> {
    grpc.ready().await.map_err(|e| e.to_string())?;
    let request = tonic::Request::new(futures::stream::once(async move { bytes }));
    let path = "/greptime.v1.GreptimeDatabase/HandleRequests";
    let path = tonic::codegen::http::uri::PathAndQuery::from_static(path);
    let reply = grpc.client_streaming(request, path, RawCodec).await;
    let reply = reply.map_err(|e| e.to_string())?.into_inner();
    let status = reply.header.and_then(|h| h.status).unwrap_or_default();
    match status.status_code {
        0 => Ok(()),
        _ => Err(status.err_msg),
    }
}

async fn sql(text: &str) -> serde_json::Value {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{HTTP}/v1/sql?db=public");
    let response = client
        .post(url)
        .form(&[("sql", text)])
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = response.json().await.unwrap();
    assert!(body.get("error").is_none(), "{text}: {body}");
    body
}

async fn count(text: &str) -> Vec<Vec<i64>> {
    let body = sql(text).await;
    let rows = body["output"][0]["records"]["rows"].as_array().unwrap();
    let row = |r: &serde_json::Value| {
        r.as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect()
    };
    rows.iter().map(row).collect()
}

async fn metrics() -> String {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let response = client.get(format!("http://{HTTP}/metrics")).send().await;
    let Ok(response) = response else {
        return String::new();
    };
    let text = response.text().await.unwrap_or_default();
    let keep = [
        "greptime_logstore_object_store_wal_",
        "greptime_mito_flush_requests_total",
        "greptime_mito_flush_bytes_total",
        "greptime_mito_write_reject_total",
        "greptime_mito_compaction_requests_total",
        "greptime_mito_compaction_total_elapsed_sum",
        "greptime_mito_compaction_total_elapsed_count",
        "greptime_mito_inflight_compaction_count",
        "greptime_mito_write_stall",
        "greptime_mito_write_buffer_bytes",
        "opendal_operation_duration_seconds_count",
        "opendal_operation_duration_seconds_sum",
        "opendal_operation_bytes_sum",
    ];
    text.lines()
        .filter(|l| !l.contains("_bucket{") && keep.iter().any(|k| l.starts_with(k)))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Twice a second: stalled requests, write buffer MiB, then what the object store WAL has
/// counted so far: whether it seals early under `durable_batch_wait_adaptive` (0 no, 1 yes, 2 and
/// 3 the same within a test), microseconds and appended bytes with sealed entries waiting
/// for an acknowledgement, the same two without, and objects created. A scrape that failed
/// leaves zeros.
async fn sample(go: Arc<AtomicBool>) -> Vec<[i64; 9]> {
    let (begun, mut out) = (Instant::now(), vec![]);
    while go.load(Ordering::Relaxed) {
        let text = metrics().await;
        let sum = |name: &str| -> f64 {
            let lines = text.lines().filter(|l| l.starts_with(name));
            lines
                .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                .sum()
        };
        out.push([
            begun.elapsed().as_millis() as i64,
            sum("greptime_mito_write_stalling_count") as i64,
            (sum("greptime_mito_write_buffer_bytes") / 1048576.0) as i64,
            sum("greptime_logstore_object_store_wal_early_seal") as i64,
            (sum("greptime_logstore_object_store_wal_waiting_seconds_total") * 1e6) as i64,
            sum("greptime_logstore_object_store_wal_waiting_appended_bytes_total") as i64,
            (sum("greptime_logstore_object_store_wal_idle_seconds_total") * 1e6) as i64,
            sum("greptime_logstore_object_store_wal_idle_appended_bytes_total") as i64,
            sum("greptime_logstore_object_store_wal_created_objects_total") as i64,
        ]);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    out
}

/// Columns of the agent observation table: name, SQL type, value type.
const AGENT_COLUMNS: [(&str, &str, ColumnDataType); 23] = [
    (
        "event_time",
        "TIMESTAMP(3) NOT NULL",
        ColumnDataType::TimestampMillisecond,
    ),
    ("biz_date", "DATE NOT NULL", ColumnDataType::Date),
    (
        "trace_id",
        "STRING NOT NULL SKIPPING INDEX",
        ColumnDataType::String,
    ),
    ("session_id", "STRING NOT NULL", ColumnDataType::String),
    (
        "observation_id",
        "STRING NOT NULL SKIPPING INDEX",
        ColumnDataType::String,
    ),
    (
        "parent_observation_id",
        "STRING NULL SKIPPING INDEX",
        ColumnDataType::String,
    ),
    ("seq_no", "BIGINT NOT NULL", ColumnDataType::Int64),
    (
        "type",
        "STRING NOT NULL INVERTED INDEX",
        ColumnDataType::String,
    ),
    (
        "status",
        "STRING NOT NULL INVERTED INDEX",
        ColumnDataType::String,
    ),
    ("tenant", "STRING NOT NULL", ColumnDataType::String),
    ("app", "STRING NOT NULL", ColumnDataType::String),
    ("environment", "STRING NOT NULL", ColumnDataType::String),
    ("task_category", "STRING NULL", ColumnDataType::String),
    ("trace_archetype", "STRING NULL", ColumnDataType::String),
    ("model", "STRING NULL", ColumnDataType::String),
    ("tool_name", "STRING NULL", ColumnDataType::String),
    ("input", "TEXT", ColumnDataType::String),
    ("output", "TEXT", ColumnDataType::String),
    ("input_tokens", "BIGINT NULL", ColumnDataType::Int64),
    ("output_tokens", "BIGINT NULL", ColumnDataType::Int64),
    ("total_cost", "DOUBLE NULL", ColumnDataType::Float64),
    ("latency_ms", "BIGINT NULL", ColumnDataType::Int64),
    ("payload", "JSON2 NOT NULL", ColumnDataType::Json),
];

/// One encoded request per batch, the same for the same run whatever the thread count.
fn generate(run: &Run, threads: usize) -> Vec<Bytes> {
    let count = run.rows / run.batch;
    let words = Words::new();
    // Every scrape writes all series once, in its own order.
    let scrapes: Vec<Vec<u32>> = if run.data == "metric" {
        (0..run.rows.div_ceil(SERIES))
            .map(|scrape| {
                let mut order: Vec<u32> = (0..SERIES as u32).collect();
                order.shuffle(&mut StdRng::seed_from_u64(1 << 40 | scrape as u64));
                order
            })
            .collect()
    } else {
        vec![]
    };
    let mut frames = vec![Bytes::new(); count];
    let part = count.div_ceil(threads);
    std::thread::scope(|scope| {
        for (chunk, frames) in frames.chunks_mut(part).enumerate() {
            let (words, scrapes) = (&words, &scrapes);
            scope.spawn(move || {
                for (i, frame) in frames.iter_mut().enumerate() {
                    let index = chunk * part + i;
                    let mut rng = StdRng::seed_from_u64(index as u64);
                    let rows = index * run.batch..(index + 1) * run.batch;
                    let rows = if run.data == "metric" {
                        metric_rows(rows, scrapes, &mut rng)
                    } else {
                        agent_rows(rows, (run.data == "english").then_some(words), &mut rng)
                    };
                    *frame = encode(rows).into();
                }
            });
        }
    });
    frames
}

fn encode(rows: Rows) -> Vec<u8> {
    GreptimeRequest {
        header: Some(RequestHeader {
            dbname: "public".to_string(),
            ..Default::default()
        }),
        request: Some(Request::RowInserts(RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "bench".to_string(),
                rows: Some(rows),
            }],
        })),
    }
    .encode_to_vec()
}

fn column(name: &str, datatype: ColumnDataType, semantic: SemanticType) -> ColumnSchema {
    let json = datatype == ColumnDataType::Json;
    ColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        semantic_type: semantic as i32,
        datatype_extension: json.then(|| ColumnDataTypeExtension {
            type_ext: Some(TypeExt::JsonNativeType(Box::new(JsonNativeTypeExtension {
                datatype: ColumnDataType::Json as i32,
                datatype_extension: None,
            }))),
        }),
        ..Default::default()
    }
}

fn row(values: Vec<Option<ValueData>>) -> Row {
    Row {
        values: values
            .into_iter()
            .map(|value_data| Value { value_data })
            .collect(),
    }
}

fn metric_rows(range: std::ops::Range<usize>, scrapes: &[Vec<u32>], rng: &mut StdRng) -> Rows {
    let regions = ["us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"];
    let states = ["user", "system", "idle", "iowait", "irq"];
    let rows = range.map(|n| {
        let series = scrapes[n / SERIES][n % SERIES] as usize;
        let hash = (series as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20;
        let source = format!(
            "{}-host-{series:05}.{}.service-{}.cpu_{}",
            series % 8,
            regions[series % 4],
            hash % 40,
            states[(hash / 40 % 5) as usize]
        );
        let base = (hash / 200 % 100_000) as f64 / 1e3;
        let value = (base + rng.random_range(-5.0..5.0)).clamp(0.0, 100.0);
        let ts = T0 + (n / SERIES) as i64 * 15_000 + rng.random_range(0..1000);
        row(vec![
            Some(ValueData::TimestampMillisecondValue(ts)),
            Some(ValueData::StringValue(source)),
            Some(ValueData::I64Value(n as i64)),
            Some(ValueData::F64Value((value * 1e3).round() / 1e3)),
        ])
    });
    Rows {
        rows: rows.collect(),
        schema: vec![
            column(
                "ts",
                ColumnDataType::TimestampMillisecond,
                SemanticType::Timestamp,
            ),
            column("source", ColumnDataType::String, SemanticType::Tag),
            column("seq_no", ColumnDataType::Int64, SemanticType::Field),
            column("reading", ColumnDataType::Float64, SemanticType::Field),
        ],
    }
}

fn agent_rows(range: std::ops::Range<usize>, words: Option<&Words>, rng: &mut StdRng) -> Rows {
    let schema = AGENT_COLUMNS
        .iter()
        .map(|(name, _, datatype)| {
            let semantic = match *name {
                "event_time" => SemanticType::Timestamp,
                "tenant" | "app" | "environment" => SemanticType::Tag,
                _ => SemanticType::Field,
            };
            column(name, *datatype, semantic)
        })
        .collect();
    let rows = range.map(|n| {
        let mut pick = |values: &[&str]| values[rng.random_range(0..values.len())].to_string();
        let kind = pick(&["retrieval", "span", "tool", "generation"]);
        let status = pick(&["timeout", "success", "failed", "blocked"]);
        let tenant = pick(&["tenant-a", "tenant-b", "tenant-c"]);
        let app = pick(&["agent-x", "agent-y", "agent-z"]);
        let environment = pick(&["prod", "staging"]);
        let category = pick(&["code", "search", "chat", ""]);
        let archetype = pick(&["branching", "linear", ""]);
        let model = pick(&["model-pro-1", "model-3x", "mini-4", "", ""]);
        let tool = pick(&[
            "deploy", "sql", "search", "browse", "", "", "", "", "", "", "", "", "", "", "", "",
        ]);
        let object = |entries: Vec<(&str, JsonValue)>| JsonValue {
            value: Some(json_value::Value::Object(JsonObject {
                entries: entries
                    .into_iter()
                    .map(|(key, value)| json_object::Entry {
                        key: key.to_string(),
                        value: Some(value),
                    })
                    .collect(),
            })),
        };
        let leaf = |text: String| JsonValue {
            value: Some(json_value::Value::Str(text)),
        };
        let attributes = object(vec![
            (
                "client_class",
                leaf(pick(&["standard", "premium", "basic"])),
            ),
            ("deploy_lane", leaf(pick(&["blue", "green"]))),
            ("guard_set", leaf(pick(&["gs-a", "gs-b"]))),
            (
                "prompt_format_version",
                leaf(pick(&["pf-1", "pf-2", "pf-3"])),
            ),
            ("rollout_ring", leaf(pick(&["stable", "beta", "early"]))),
            ("request_id", leaf(format!("rq-{n:012}"))),
            (
                "search_strategy",
                leaf(pick(&["dense", "sparse", "hybrid"])),
            ),
            ("source_surface", leaf(pick(&["chat", "api", "web"]))),
            (
                "traffic_group",
                leaf(pick(&["g1", "g2", "g3", "g4", "g5", "g6", "g7", "g8"])),
            ),
            ("workflow_kind", leaf(pick(&["w1", "w2", "w3"]))),
        ]);
        let stop = leaf(pick(&["done", "length", "tool_call", "error"]));
        let hit = JsonValue {
            value: Some(json_value::Value::Boolean(rng.random())),
        };
        let provider = object(vec![("cache_hit", hit), ("stop_reason", stop)]);
        let (input, output) = match words {
            Some(words) => (words.text(rng), words.text(rng)),
            None => ("bench input".to_string(), "bench output 1".to_string()),
        };
        let text = |s: String| (!s.is_empty()).then_some(ValueData::StringValue(s));
        let mut tokens = || {
            let n = rng.random_range(10..2000);
            rng.random_bool(0.75).then_some(ValueData::I64Value(n))
        };
        let (input_tokens, output_tokens) = (tokens(), tokens());
        row(vec![
            Some(ValueData::TimestampMillisecondValue(
                T0 + rng.random_range(0..WINDOW),
            )),
            Some(ValueData::DateValue((T0 / 86_400_000) as i32)),
            text(format!("bn-trace-{n:012}")),
            text(format!("bn-sess-{:06}", n % 5000)),
            text(format!("obs-bn-{n:012}")),
            None,
            Some(ValueData::I64Value(n as i64)),
            text(kind),
            text(status),
            text(tenant),
            text(app),
            text(environment),
            text(category),
            text(archetype),
            text(model),
            text(tool),
            text(input),
            text(output),
            input_tokens,
            output_tokens,
            Some(ValueData::F64Value(
                rng.random_range(0..25_000) as f64 / 1e4,
            )),
            Some(ValueData::I64Value(rng.random_range(5..5000))),
            Some(ValueData::JsonValue(object(vec![
                ("attr", attributes),
                ("provider", provider),
            ]))),
        ])
    });
    Rows {
        rows: rows.collect(),
        schema,
    }
}

/// 20,000 made-up words with the lengths and letters of English ones, drawn with a Zipf-like skew.
struct Words {
    words: Vec<String>,
    weights: Vec<f64>,
}

impl Words {
    fn new() -> Self {
        let letters: Vec<char> = "eairontlsucdmphgybfkwvzxjq".chars().collect();
        let shares = [
            112, 87, 79, 73, 69, 64, 63, 60, 58, 41, 40, 36, 31, 31, 26, 24, 24, 22, 15, 13, 12,
            10, 4, 3, 2, 2,
        ];
        let lengths = [1, 11, 42, 81, 143, 196, 252, 275];
        let mut rng = StdRng::seed_from_u64(1);
        let mut draw = |shares: &[u32]| {
            let mut at = rng.random_range(0..shares.iter().sum::<u32>());
            shares
                .iter()
                .position(|s| {
                    at < *s || {
                        at -= s;
                        false
                    }
                })
                .unwrap()
        };
        let words = (0..20_000)
            .map(|_| {
                (0..draw(&lengths) + 2)
                    .map(|_| letters[draw(&shares)])
                    .collect()
            })
            .collect();
        let mut total = 0.0;
        let weights = (0..20_000)
            .map(|i| {
                total += 1.0 / (i as f64 + 10.0);
                total
            })
            .collect();
        Words { words, weights }
    }

    /// 400 characters.
    fn text(&self, rng: &mut StdRng) -> String {
        let mut text = String::with_capacity(410);
        while text.len() < 400 {
            if !text.is_empty() {
                text.push(' ');
            }
            let at = rng.random_range(0.0..*self.weights.last().unwrap());
            text.push_str(&self.words[self.weights.partition_point(|w| *w <= at)]);
        }
        text.truncate(400);
        text
    }
}
