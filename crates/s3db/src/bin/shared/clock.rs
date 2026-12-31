//! `s3db-inspect clock`: [`s3db::clock_skew`] from a shell, and the one place that sets a clock.

use super::{USAGE, utc};
use anyhow::{Result, bail};
use rustix::io::Errno;
use rustix::time::{ClockId, Timespec, clock_settime};
use s3db::clock_skew::{learn, proven_time};
use s3db::{Backend, ClockVerdict};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// The exit status if there is no other clock to tell by.
const NOTHING_TELLS: i32 = 2;

pub async fn run(backend: &Arc<dyn Backend>, operands: &[String]) -> Result<()> {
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
