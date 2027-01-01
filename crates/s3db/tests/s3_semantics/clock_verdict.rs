//! Which clock is the wrong one, and what is said of it.

use super::wrong_clock::*;
use super::*;
use s3db::clock_skew::{learn, proven_time, status};
use s3db::ttl::set_ttl;
use s3db::{ClockVerdict, HealthProbe, MaintenanceScanner, gc};
use std::process::Command;
use std::time::UNIX_EPOCH;
use tokio::net::UdpSocket;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

const HALF_AN_HOUR_MS: u64 = 30 * 60 * 1000;

/// What a time server that is right answers to `request`.
fn answer(request: &[u8], now: SystemTime) -> Vec<u8> {
    let since_1900 = now.duration_since(UNIX_EPOCH).unwrap() + Duration::from_secs(2_208_988_800);
    let mut answer = vec![0u8; 48];
    (answer[0], answer[1]) = (0x24, 2);
    answer[24..32].copy_from_slice(&request[40..48]);
    // Only the last bits, as it is: they start again in 2036.
    answer[40..44].copy_from_slice(&(since_1900.as_secs() as u32).to_be_bytes());
    answer
}

/// Starts one that answers with what `respond` makes of each request, and returns its address.
async fn server(respond: impl Fn(&[u8]) -> Vec<Vec<u8>> + Send + 'static) -> String {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut request = [0u8; 512];
        while let Ok((length, from)) = socket.recv_from(&mut request).await {
            assert_eq!(length, 48);
            for answer in respond(&request[..length]) {
                socket.send_to(&answer, from).await.unwrap();
            }
        }
    });
    address
}

pub(super) async fn time_server(now: impl Fn() -> SystemTime + Send + 'static) -> String {
    server(move |request| vec![answer(request, now())]).await
}

/// One this many seconds later than this machine.
async fn time_server_at(offset: i64) -> String {
    time_server(move || moved(SystemTime::now(), offset)).await
}

/// A store and time servers at these seconds from this machine.
async fn clocks_at(store: i64, servers: &[i64]) -> (Served, Arc<dyn Backend>) {
    let (fake, _) = Fake::start_alone_at(store, false).await;
    for offset in servers {
        let server = time_server_at(*offset).await;
        fake.time_servers.lock().unwrap().push(server);
    }
    let s3 = fake.connect();
    (fake, s3)
}

/// Seconds from this machine of what is written now.
async fn writes_at(s3: &dyn Backend) -> i64 {
    set_ttl(s3, &cipher(), &WIDGETS, "w", HALF_AN_HOUR).await.unwrap();
    let written = deadline_ms(s3, "w").await - HALF_AN_HOUR_MS;
    let apart = i64::try_from(written).unwrap() - i64::try_from(to_ms(SystemTime::now())).unwrap();
    (apart + 30_000).div_euclid(MINUTE * 1000) * MINUTE
}

/// Whether an entry whose deadline was this many seconds from this machine's time goes.
async fn expires_at(fake: &Fake, offset: i64) -> bool {
    // As by somebody with a clock that agrees with the store's, who sees no difference.
    let (plain, setter) = Fake::start(Endpoint::Aws).await;
    put(&*setter, "a", 1).await;
    set_expiry(&*setter, &cipher(), &WIDGETS, "a", moved(SystemTime::now(), offset))
        .await
        .unwrap();
    for (key, (body, _)) in plain.objects.lock().unwrap().iter() {
        fake.store(key, body);
    }
    let swept = MaintenanceScanner::new(GcConfig::default())
        .with_expiry_config(hard())
        .run(&*fake.connect(), &cipher(), &[&WIDGETS])
        .await
        .unwrap();
    swept[0].expiry.expired == 1
}

#[tokio::test]
async fn it_takes_three_clocks_to_tell_which_is_wrong() {
    use ClockVerdict::*;
    let (day, two_hours) = (24 * HOUR, 2 * HOUR);
    // The store, the time servers, the verdict, what is written and what is deleted by.
    let cases: [(i64, &[i64], ClockVerdict, i64, i64); 17] = [
        (0, &[], Right, 0, 0),
        (4 * MINUTE, &[-4 * MINUTE], Right, 0, 0),
        (HOUR, &[HOUR], MachineWrong, HOUR, HOUR),
        (-HOUR, &[-HOUR], MachineWrong, -HOUR, -HOUR),
        (-day, &[2 * MINUTE - day], MachineWrong, -day, -day),
        // Others may have written what the store says, so one that is behind counts for what is deleted.
        (HOUR, &[0], StoreWrong, 0, 0),
        (-HOUR, &[0], StoreWrong, 0, -HOUR),
        (HOUR, &[], Undecided, HOUR, 0),
        (-HOUR, &[], Undecided, 0, -HOUR),
        (HOUR, &[two_hours], Undecided, two_hours, 0),
        (HOUR, &[-HOUR], Undecided, HOUR, -HOUR),
        // The store may be on this machine, and have its clock.
        (0, &[HOUR], Undecided, HOUR, 0),
        (0, &[-HOUR], Undecided, 0, -HOUR),
        (0, &[HOUR, HOUR], BothWrong, HOUR, 0),
        (-HOUR, &[HOUR, HOUR], BothWrong, HOUR, -HOUR),
        (0, &[0, HOUR], TimeServerWrong, 0, 0),
        (HOUR, &[HOUR, day], MachineWrong, HOUR, HOUR),
    ];
    for (store, servers, verdict, writes, deletes) in cases {
        let case = format!("{store} {servers:?}");
        let (fake, s3) = clocks_at(store, servers).await;
        assert_eq!(learn(&*s3).await.verdict, verdict, "{case}");
        assert_eq!(status(&*s3).verdict, verdict, "{case}");
        assert_eq!(status(&*s3).is_skewed(), verdict != Right, "{case}");
        assert_eq!(writes_at(&*s3).await, writes, "{case}");
        assert!(!expires_at(&fake, deletes + 2 * MINUTE).await, "{case}");
        assert!(expires_at(&fake, deletes - 2 * MINUTE).await, "{case}");

        let proven = proven_time(&*s3).await;
        let is_proven = !servers.is_empty() && verdict != Undecided;
        assert_eq!(proven.is_ok(), is_proven, "{case}: {proven:?}");
        if let Ok(proven) = proven {
            let right = to_ms(moved(SystemTime::now(), writes));
            assert!(to_ms(proven).abs_diff(right) < 5 * 60 * 1000, "{case}");
        }
    }
}

/// Without any configured, nothing is asked but of the store: there is no other address in a config to look at.
#[tokio::test]
async fn the_configuration_only_takes_servers() {
    let config = |servers: &str| -> anyhow::Result<Arc<dyn Backend>> {
        let common = "bucket = 'b'\naccess_key_id = 'a'\nsecret_access_key = 's'";
        let r2 = toml::from_str::<BackendConfig>(&format!(
            "driver = 'r2'\naccount_id = 'abc'\n{common}\ntime_servers = {servers}"
        ))?;
        build_backend(&r2)?;
        build_backend(&toml::from_str(&format!(
            "driver = 's3'\n{common}\ntime_servers = {servers}"
        ))?)
    };
    for right in [
        "[]",
        "['ntp.example', '192.0.2.1:1123', '2001:db8::1', '[2001:db8::1]:123']",
    ] {
        config(right).unwrap();
    }
    for wrong in [
        "['']",
        "['ntp://a']",
        "['a b']",
        "['a:0']",
        "['a:x']",
        "['a:123:4']",
        "[':123']",
        "['[a]:1']",
        "'a'",
    ] {
        assert!(config(wrong).is_err(), "{wrong}");
    }
}

#[tokio::test]
async fn an_answer_that_is_not_one_of_a_time_server_is_not_taken() {
    let hour_later = || moved(SystemTime::now(), HOUR);
    let changed = move |at: usize, to: u8| {
        move |request: &[u8]| {
            let mut answer = answer(request, hour_later());
            answer[at] = to;
            vec![answer]
        }
    };
    let long_gone = |request: &[u8]| vec![answer(request, UNIX_EPOCH + Duration::from_secs(1_000_000_000))];
    let servers = [
        // Not to this request, from another client, not synchronized, a refusal, and too far from any source.
        server(changed(24, 0)).await,
        server(changed(0, 0x23)).await,
        server(changed(0, 0xe4)).await,
        server(changed(1, 0)).await,
        server(changed(1, 16)).await,
        server(move |request| vec![answer(request, hour_later())[..47].to_vec(), Vec::new()]).await,
        server(long_gone).await,
        server(|_| Vec::new()).await,
        "localhost.invalid".to_string(),
    ];
    let (fake, _) = Fake::start_alone_at(HOUR, false).await;
    *fake.time_servers.lock().unwrap() = servers.to_vec();
    let s3 = fake.connect();
    let known = learn(&*s3).await;
    assert_eq!(
        (known.verdict, known.time_server_ahead_secs),
        (ClockVerdict::Undecided, None)
    );

    // One that is good after some that aren't still counts.
    let mixed = server(move |request| {
        let good = answer(request, hour_later());
        vec![b"noise".to_vec(), good[..40].to_vec(), good]
    });
    *fake.time_servers.lock().unwrap() = vec![mixed.await];
    assert_eq!(learn(&*fake.connect()).await.verdict, ClockVerdict::MachineWrong);
}

/// What was stored long ago by a clock that has been set since looks older than it is, and may still be needed.
#[tokio::test]
async fn markers_stay_while_the_clock_of_the_store_is_in_doubt() {
    const MARKER: &[u8] = b"s3db deleted object\n";
    for (offset, has_server, goes) in [(0, false, true), (HOUR, true, true), (HOUR, false, false)] {
        let (fake, s3) = match has_server {
            true => Fake::start_at(offset, false).await,
            false => Fake::start_alone_at(offset, false).await,
        };
        put(&*s3, "a", 1).await;
        assert_eq!(WIDGETS.delete(&*s3, &cipher(), "a").await.unwrap(), PurgeState::Purged);
        fake.store_long_ago("widgets/old.json", MARKER);
        learn(&*s3).await;
        for _ in 0..3 {
            s3.list_prefix("widgets/").await.unwrap();
        }
        let is_there = fake.objects.lock().unwrap().get("widgets/old.json").cloned();
        assert_eq!(is_there.is_none_or(|(body, _)| body != MARKER), goes, "{offset}");
    }
}

/// What is logged about the clock.
#[derive(Clone, Default)]
struct OfTheClock(Arc<Mutex<Vec<(Level, String)>>>);

impl OfTheClock {
    fn take(&self) -> Vec<(Level, String)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl Subscriber for OfTheClock {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() == "s3db::clock" {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().unwrap().push((*event.metadata().level(), message.0));
        }
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Over a minute, since it goes by a clock that a test can't move.
#[tokio::test]
async fn it_is_an_error_for_as_long_as_it_lasts() {
    let logged = OfTheClock::default();
    let _guard = log_capture::set_default(logged.clone());
    // Not a whole hour, or the seconds that a `Date` leaves out would make it 59 minutes.
    let (_fake, s3) = Fake::start_at(HOUR + 30, true).await;
    let work = async || {
        for value in 0..3 {
            put(&*s3, "a", value).await;
            let _ = gc::sweep(&*s3, &cipher(), &WIDGETS, &GcConfig::default())
                .await
                .unwrap();
        }
    };
    work().await;
    let first = logged.take();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].0, Level::ERROR);
    for said in ["this machine is WRONG", "1h 0m ", "NTP", "node", "time zone"] {
        assert!(first[0].1.contains(said), "{said}: {}", first[0].1);
    }
    tokio::time::sleep(Duration::from_secs(61)).await;
    work().await;
    let second = logged.take();
    assert_eq!(second.len(), 1, "{second:?}");
    assert!(second[0].1.contains("found 1m "), "{}", second[0].1);
    assert!(status(&*s3).lasting.unwrap() >= Duration::from_secs(61));
}

#[tokio::test]
async fn what_is_logged_says_which_clock_it_is() {
    let cases: [(i64, &[i64], usize, &str, bool); 6] = [
        (0, &[], 0, "", false),
        (0, &[0], 0, "", false),
        (HOUR + 20 * MINUTE, &[0], 1, "the clock of the STORE is WRONG", false),
        (-HOUR, &[], 1, "nothing tells which is wrong", true),
        (5 * HOUR + 30 * MINUTE, &[], 1, "time_servers", true),
        (30 * HOUR + 30, &[0], 1, "1d 6h 0m later", false),
    ];
    for (store, servers, count, said, is_like_a_zone) in cases {
        let logged = OfTheClock::default();
        let _guard = log_capture::set_default(logged.clone());
        let (_fake, s3) = clocks_at(store, servers).await;
        writes_at(&*s3).await;
        let logged = logged.take();
        assert_eq!(logged.len(), count, "{store}: {logged:?}");
        for (level, message) in logged {
            assert_eq!(level, Level::ERROR);
            assert!(message.contains(said), "{message}");
            assert_eq!(message.contains("time zone"), is_like_a_zone, "{message}");
        }
    }
}

/// Without its time nothing goes for its age, which isn't for a clock being wrong.
#[tokio::test]
async fn a_store_that_does_not_say_its_time_is_warned_of_once() {
    let logged = OfTheClock::default();
    let _guard = log_capture::set_default(logged.clone());
    let (fake, s3) = Fake::start_alone_at(0, false).await;
    fake.clock.lock().unwrap().always_silent();
    for value in 0..3 {
        put(&*s3, "a", value).await;
        let _ = gc::sweep(&*s3, &cipher(), &WIDGETS, &GcConfig::default())
            .await
            .unwrap();
    }
    let logged = logged.take();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].0, Level::WARN);
    assert_eq!(status(&*s3).verdict, ClockVerdict::Unknown);
}

#[tokio::test]
async fn a_health_check_has_the_clock_without_a_request_for_it() {
    let (fake, s3) = Fake::start_alone_at(-HOUR, false).await;
    let probe = HealthProbe::new(s3);
    assert_eq!(probe.clock().verdict, ClockVerdict::Unknown);
    assert!(probe.ready().await && probe.ready().await);
    let requests = fake.seen.lock().unwrap().len();
    let clock = probe.clock();
    assert_eq!(clock.verdict, ClockVerdict::Undecided);
    assert_near_secs(clock.store_ahead_secs.unwrap(), -HOUR);
    assert!(clock.lasting.is_some() && probe.last_ready());
    assert_eq!(fake.seen.lock().unwrap().len(), requests);
    let shown = serde_json::to_value(clock).unwrap();
    assert_eq!(shown["verdict"], "undecided");
    assert!(shown["lasting_secs"].is_u64());
}

fn assert_near_secs(seconds: i64, expected: i64) {
    assert!(seconds.abs_diff(expected) < 60, "{seconds} {expected}");
}

/// The last Sunday of March in Europe, the second one in America, the first of November there, and a new year.
#[tokio::test]
async fn a_change_of_the_hour_somewhere_is_none_here() {
    for change in [1_806_195_600, 1_805_018_400, 1_825_578_000, 1_830_297_600] {
        let now = i64::try_from(to_ms(SystemTime::now()) / 1000).unwrap();
        let (fake, s3) = Fake::start_at(change - 10 * MINUTE - now, false).await;
        put(&*s3, "a", 1).await;
        set_ttl(&*s3, &cipher(), &WIDGETS, "a", HALF_AN_HOUR).await.unwrap();
        assert_near(deadline_ms(&*s3, "a").await, fake.now_ms() + HALF_AN_HOUR_MS);
        fake.set_offset(change + 18 * MINUTE - now);
        assert_eq!(expired(&*fake.connect(), SystemTime::now()).await, 0);
        fake.set_offset(change + 22 * MINUTE - now);
        let swept = MaintenanceScanner::new(GcConfig::default()).with_expiry_config(hard());
        let swept = swept.run(&*fake.connect(), &cipher(), &[&WIDGETS]).await.unwrap();
        assert_eq!(swept[0].expiry.expired, 1);
    }
}

/// Runs others of these where the machine says that it is somewhere else.
#[test]
fn the_time_zone_of_the_machine_changes_nothing() {
    for zone in [
        "America/Los_Angeles",
        "Asia/Kolkata",
        "EST5EDT,M3.2.0,M11.1.0",
        "nowhere",
    ] {
        let ran = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "clock_verdict::a_change_of_the_hour_somewhere_is_none_here"])
            .args(["clock_verdict::it_takes_three_clocks_to_tell_which_is_wrong"])
            .args(["wrong_clock::what_is_written_has_the_time_of_the_store"])
            .args(["wrong_clock::a_deadline_that_the_application_gives_is_of_the_clock_of_this_machine"])
            .env("TZ", zone)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&ran.stdout);
        assert!(ran.status.success() && said.contains("4 passed"), "{zone}: {said}");
    }
}

/// Never with `--yes` where it would be set: whoever runs this may be root.
pub(super) async fn clock_command(fake: &Fake, zone: &str, flags: &[&str]) -> (Option<i32>, String) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.json");
    let servers = fake.time_servers.lock().unwrap().clone();
    let json = serde_json::json!({
        "driver": "s3", "bucket": "b", "access_key_id": "AKIDEXAMPLE", "secret_access_key": "secret",
        "endpoint_url": format!("http://{}", fake.addr), "path_style": true, "allow_insecure_http": true,
        "time_servers": servers,
    });
    std::fs::write(&config, json.to_string()).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_s3db-inspect"));
    command.arg("--config").arg(&config).arg("clock").args(flags);
    command.env("S3DB_PASSPHRASE", "compat fixture passphrase");
    command.env_remove("S3DB_RETIRED_PASSPHRASES");
    command.env("TZ", zone).stdin(std::process::Stdio::null());
    // Not on this thread, on which the fakes answer.
    let ran = tokio::task::spawn_blocking(move || command.output())
        .await
        .unwrap()
        .unwrap();
    let said = [ran.stdout, ran.stderr].concat();
    (ran.status.code(), String::from_utf8(said).unwrap())
}

#[tokio::test]
async fn the_shell_says_which_clock_is_wrong() {
    for (store, servers, code, said) in [
        (0, vec![0], 0, "the clocks agree"),
        (HOUR, vec![HOUR], 1, "this machine is WRONG"),
        (HOUR, vec![], 1, "nothing tells which is wrong"),
    ] {
        let (fake, _) = clocks_at(store, &servers).await;
        let (exit, output) = clock_command(&fake, "Asia/Kolkata", &[]).await;
        assert_eq!(exit, Some(code), "{output}");
        assert!(output.contains(said), "{output}");
    }
}

/// `--yes` only where there is nothing to set it to, or no need.
#[tokio::test]
async fn the_clock_is_only_set_by_one_that_is_proven() {
    let (fake, _) = clocks_at(-HOUR, &[-HOUR]).await;
    let is_right_now = |output: &str| {
        // To the minute, and it may just be changing.
        let now = i64::try_from(fake.now_ms() / 1000).unwrap();
        let minute = |seconds: i64| {
            let time = aws_sdk_s3::primitives::DateTime::from_secs(seconds);
            let text = time.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime).unwrap();
            text[..text.rfind(':').unwrap()].to_string()
        };
        [now - 30, now + 30]
            .iter()
            .any(|at| output.contains(&format!("to {}", minute(*at))))
    };
    for zone in ["UTC", "America/Los_Angeles"] {
        let (exit, output) = clock_command(&fake, zone, &["--set"]).await;
        assert_eq!(exit, Some(0), "{output}");
        assert!(output.contains("would set") && is_right_now(&output), "{output}");
        assert!(output.contains("Z, and with it"), "{output}");
    }
    for (store, servers) in [(HOUR, vec![]), (HOUR, vec![2 * HOUR]), (0, vec![HOUR]), (0, vec![])] {
        let (fake, _) = clocks_at(store, &servers).await;
        let (exit, output) = clock_command(&fake, "UTC", &["--set", "--yes"]).await;
        assert_eq!(exit, Some(1), "{output}");
        assert!(output.contains("none can be trusted"), "{output}");
    }
    for (store, servers) in [(0, vec![0]), (HOUR, vec![0])] {
        let (fake, _) = clocks_at(store, &servers).await;
        let (exit, output) = clock_command(&fake, "UTC", &["--set", "--yes"]).await;
        assert_eq!(exit, Some(0), "{output}");
        assert!(output.contains("nothing to set"), "{output}");
    }
    assert_eq!(clock_command(&fake, "UTC", &["--yes"]).await.0, Some(1));
}
