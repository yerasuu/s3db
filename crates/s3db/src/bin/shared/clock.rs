//! `s3db-inspect clock`: [`s3db::clock_skew`] from a shell, and the one place that sets a clock.

use super::compat::{algorithm, cipher_to_write};
use super::shared::printable;
use super::{Encryption, USAGE, utc};
use anyhow::{Context, Result, bail};
use rustix::io::Errno;
use rustix::time::{ClockId, Timespec, clock_settime};
use s3db::clock_skew::{ClockOffset, RepairOptions, RepairReport, WrongClock, check, learn, proven_time, repair};
use s3db::{Backend, CipherAlgorithm, ClockVerdict, GcConfig};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The exit status if there is no other clock to tell by.
const NOTHING_TELLS: i32 = 2;

pub async fn run(backend: &Arc<dyn Backend>, encryption: Encryption, operands: &[String]) -> Result<()> {
    if let Some((command, flags)) = operands.split_first()
        && command == "stored"
    {
        return stored(backend, encryption, flags).await;
    }
    let flags: Vec<&str> = operands.iter().map(String::as_str).collect();
    let (sets, is_sure) = match flags.as_slice() {
        [] => (false, false),
        ["--set"] => (true, false),
        ["--set", "--yes"] => (true, true),
        _ => bail!("clock takes --set, and --yes after it\n{USAGE}"),
    };
    let status = learn(backend.as_ref()).await;
    println!("this machine: {}", utc::format(SystemTime::now()));
    println!("{status}");
    if sets {
        return set(backend.as_ref(), status.verdict, is_sure).await;
    }
    match status.verdict {
        ClockVerdict::Right => Ok(()),
        ClockVerdict::Unknown => std::process::exit(NOTHING_TELLS),
        _ => std::process::exit(1),
    }
}

async fn set(backend: &dyn Backend, verdict: ClockVerdict, is_sure: bool) -> Result<()> {
    let right = proven_time(backend).await?;
    if !matches!(verdict, ClockVerdict::MachineWrong | ClockVerdict::BothWrong) {
        println!("the clock of this machine is right, there is nothing to set");
        return Ok(());
    }
    if !is_sure {
        println!(
            "would set the clock of this machine to {}, and with it that of its host and of every container and pod \
             there: run it again with --yes",
            utc::format(right)
        );
        return Ok(());
    }
    // Asked for again, since what is above was the time then.
    let right = proven_time(backend).await?.duration_since(UNIX_EPOCH)?;
    let time = Timespec {
        tv_sec: right.as_secs().try_into()?,
        tv_nsec: right.subsec_nanos().into(),
    };
    match clock_settime(ClockId::Realtime, time) {
        Ok(()) => {
            println!(
                "set to {}. Have NTP keep it (`timedatectl set-ntp true`), or it will be wrong again, and store it in \
                 the hardware clock, in UTC: hwclock --systohc --utc",
                utc::format(SystemTime::now())
            );
            Ok(())
        }
        Err(Errno::PERM | Errno::ACCESS) => bail!(
            "this process may not set the clock: that takes root with CAP_SYS_TIME, which a container doesn't have. The \
             clock is that of the host or node, so set it there, as root: `timedatectl set-ntp true` with \
             systemd-timesyncd, or `systemctl enable --now chronyd` and `chronyc makestep` with chrony; without NTP, \
             `date -u -s {}`; and then `hwclock --systohc --utc`. For a Kubernetes node: `kubectl debug node/<node> -it \
             --image=busybox --profile=sysadmin -- chroot /host`, and there the same",
            utc::format(proven_time(backend).await?)
        ),
        Err(error) => Err(anyhow::Error::from(error).context("setting the clock")),
    }
}

struct Stored {
    writes: bool,
    algorithm: Option<CipherAlgorithm>,
    options: RepairOptions,
}

fn parse_stored(flags: &[String]) -> Result<Stored> {
    let mut args = Stored {
        writes: false,
        algorithm: None,
        options: RepairOptions::default(),
    };
    let (mut history, mut tombstones) = (None, None);
    let mut wrong = Wrong::default();
    let mut flags = flags.iter();
    while let Some(flag) = flags.next() {
        let mut value = || flags.next().with_context(|| format!("{flag} needs a value"));
        let seconds = |value: &String| {
            let seconds = value
                .parse()
                .with_context(|| format!("{flag} takes a number of seconds"))?;
            anyhow::Ok(Duration::from_secs(seconds))
        };
        match flag.as_str() {
            "--apply" => args.writes = true,
            "--allow-due" => args.options = args.options.allow_due(),
            "--store-always-right" => args.options = args.options.with_store_always_right(),
            "--history-max-age-secs" => history = Some(seconds(value()?)?),
            "--tombstone-purge-age-secs" => tombstones = Some(seconds(value()?)?),
            "--clock-behind-secs" => wrong.set_offset(ClockOffset::Behind(seconds(value()?)?))?,
            "--clock-ahead-secs" => wrong.set_offset(ClockOffset::Ahead(seconds(value()?)?))?,
            "--from" => wrong.from = Some(utc::parse(value()?)?),
            "--to" => wrong.to = Some(utc::parse(value()?)?),
            "--unsaid-deadlines" => wrong.has_unsaid_deadlines = true,
            "--algorithm" => args.algorithm = Some(algorithm(value()?)?),
            _ => bail!("unrecognized argument {flag:?}\n{USAGE}"),
        }
    }
    args.options = match (history, tombstones) {
        (None, None) => args.options,
        // The default of either may not be what the application has.
        (Some(history), Some(tombstones)) => args.options.with_gc(
            GcConfig::default()
                .with_history_max_age(Some(history).filter(|age| !age.is_zero()))
                .with_tombstone_purge_age(tombstones),
        ),
        _ => bail!("--history-max-age-secs and --tombstone-purge-age-secs go together"),
    };
    if let Some(clock) = wrong.clock()? {
        args.options = args.options.with_wrong_clock(clock);
    }
    Ok(args)
}

/// The flags that say how a clock was wrong.
#[derive(Default)]
struct Wrong {
    offset: Option<ClockOffset>,
    from: Option<SystemTime>,
    to: Option<SystemTime>,
    has_unsaid_deadlines: bool,
}

impl Wrong {
    fn set_offset(&mut self, offset: ClockOffset) -> Result<()> {
        match self.offset.replace(offset) {
            None => Ok(()),
            Some(_) => bail!("a clock is said to be off once, --clock-behind-secs or --clock-ahead-secs"),
        }
    }

    fn clock(self) -> Result<Option<WrongClock>> {
        let (offset, from, to) = match (self.offset, self.from, self.to) {
            (None, None, None) if !self.has_unsaid_deadlines => return Ok(None),
            (Some(offset), Some(from), Some(to)) => (offset, from, to),
            _ => bail!(
                "--clock-behind-secs or --clock-ahead-secs, --from and --to go together, and --unsaid-deadlines with them"
            ),
        };
        let clock = WrongClock::new(offset, from, to)?;
        let (by, way) = match offset {
            ClockOffset::Behind(by) => (by, "behind"),
            ClockOffset::Ahead(by) => (by, "ahead"),
        };
        // It may have been given in another zone.
        println!(
            "a clock that was {} s {way}, for what was stored from {} to {}",
            by.as_secs(),
            utc::format(from),
            utc::format(to)
        );
        Ok(Some(match self.has_unsaid_deadlines {
            true => clock.with_unsaid_deadlines(),
            false => clock,
        }))
    }
}

/// `clock stored`.
async fn stored(backend: &Arc<dyn Backend>, encryption: Encryption, flags: &[String]) -> Result<()> {
    // Before the key is derived, so that a mistake costs nothing.
    let args = parse_stored(flags)?;
    let report = match args.writes {
        true => {
            let cipher = cipher_to_write(backend, encryption, args.algorithm).await?;
            repair(backend.as_ref(), &cipher, &args.options).await?
        }
        false => {
            let cipher = super::cipher_for(backend, encryption).await?;
            check(backend.as_ref(), &cipher, &args.options).await?
        }
    };
    print_stored(&report, args.writes);
    if !report.left.is_empty() || (!args.writes && !report.skewed.is_empty()) {
        std::process::exit(1);
    }
    Ok(())
}

fn print_stored(report: &RepairReport, writes: bool) {
    let done = if writes { "CORRECTED" } else { "WRONG" };
    for skewed in &report.skewed {
        let due = match (skewed.becomes_due, writes) {
            (false, _) => "",
            (true, false) => ", and A SWEEP WOULD THEN DELETE what it is of",
            (true, true) => ", and A SWEEP CAN NOW DELETE what it is of",
        };
        let (of, key) = (skewed.of, printable(&skewed.key));
        let recorded = utc::format_ms(skewed.recorded_at_ms);
        let stored = utc::format_ms(skewed.stored_at_ms);
        match skewed.is_proven {
            true => println!("{done} {of} {key}: {recorded} is later than when it was stored, {stored}{due}"),
            false => println!(
                "{done} {of} {key}: {recorded} by that clock was {}, and it was stored {stored}{due}",
                utc::format_ms(skewed.corrected_at_ms)
            ),
        }
    }
    let at = |ms: Option<u64>| ms.map_or_else(|| "unknown".to_string(), utc::format_ms);
    for left in &report.left {
        println!(
            "LEFT {} {}: {} (it says {}, stored {})",
            left.of,
            printable(&left.key),
            printable(&left.why.to_string()),
            at(left.recorded_at_ms),
            at(left.stored_at_ms)
        );
    }
    // Any number of records may have been written again later, with nothing wrong.
    let mut unproven = BTreeMap::<String, u64>::new();
    for left in &report.unproven {
        *unproven.entry(format!("{}: {}", left.of, left.why)).or_default() += 1;
    }
    for (what, count) in unproven {
        println!("NOT PROVEN {count} {what}");
    }
    let omitted = report.skewed.omitted() + report.left.omitted() + report.unproven.omitted();
    if omitted > 0 {
        println!("and {omitted} more that aren't listed");
    }
    println!(
        "{} records with a time: {} {}, {} of them due for a sweep; {} left; {} not proven",
        report.records,
        report.skewed.total(),
        done.to_lowercase(),
        report.becoming_due,
        report.left.total(),
        report.unproven.total()
    );
}
