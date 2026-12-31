//! Asks a time server what time it is, by SNTP (RFC 4330).
//!
//! The answers aren't authenticated: whoever is on the way can give any time. So one alone decides nothing, see
//! [`super::verdict`].

use super::{EARLIEST_POSSIBLE, LATEST_POSSIBLE, millis};
use crate::error::check;
use anyhow::{Context, Result};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::{UdpSocket, lookup_host};

const DEFAULT_PORT: u16 = 123;
/// For the name and the answer together. Whoever waits for it has something to write.
const MAX_WAIT: Duration = Duration::from_secs(3);
/// Of those that a name has.
const MAX_ADDRESSES: usize = 2;
const PACKET: usize = 48;
/// From 1900 to 1970.
const TO_UNIX_SECS: u64 = 2_208_988_800;

/// A server as the configuration has it: `host`, `host:port`, or an IPv6 address, in brackets if there is a port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TimeServer {
    host: String,
    port: u16,
}

impl FromStr for TimeServer {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let (host, port) = if text.parse::<Ipv6Addr>().is_ok() {
            (text, DEFAULT_PORT)
        } else {
            match text.rsplit_once(':') {
                Some((host, port)) => (host, port.parse().ok().filter(|port| *port != 0).unwrap_or(0)),
                None => (text, DEFAULT_PORT),
            }
        };
        let bracketed = host.strip_prefix('[').and_then(|host| host.strip_suffix(']'));
        let is_name = !host.is_empty()
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'));
        let is_ipv6 = bracketed.unwrap_or(host).parse::<Ipv6Addr>().is_ok();
        check!(
            Config,
            port != 0 && (is_name || is_ipv6),
            "time server {text:?} is neither a host nor host:port"
        );
        Ok(TimeServer {
            host: bracketed.unwrap_or(host).to_string(),
            port,
        })
    }
}

impl TimeServer {
    /// How many milliseconds later than this machine's clock it is.
    pub(super) async fn ask(&self) -> Result<i64> {
        tokio::time::timeout(MAX_WAIT, self.ask_addresses())
            .await
            .context("no answer in time")?
    }

    async fn ask_addresses(&self) -> Result<i64> {
        let mut last = None;
        for address in lookup_host((self.host.as_str(), self.port)).await?.take(MAX_ADDRESSES) {
            match tokio::time::timeout(MAX_WAIT / 2, ask(address)).await {
                Ok(Ok(offset_ms)) => return Ok(offset_ms),
                Ok(Err(error)) => last = Some(error),
                Err(late) => last = Some(late.into()),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("its name has no address")))
    }
}

async fn ask(address: SocketAddr) -> Result<i64> {
    let any: IpAddr = match address {
        SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    };
    let socket = UdpSocket::bind((any, 0)).await?;
    // From then on nothing is taken from any other address.
    socket.connect(address).await?;
    let mut request = [0u8; PACKET];
    // Version 4, from a client.
    request[0] = 0x23;
    // In the place of the time, which is nobody's business: the answer repeats it, so that nobody who hasn't seen the
    // request can make one up.
    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|e| anyhow::anyhow!("generating the request to a time server: {e}"))?;
    request[40..].copy_from_slice(&nonce);
    let sent = Instant::now();
    socket.send(&request).await?;
    let mut answer = [0u8; 1024];
    loop {
        let length = socket.recv(&mut answer).await?;
        let (elapsed, wall) = (sent.elapsed(), SystemTime::now());
        if let Some(time) = answer.get(..length).and_then(|answer| read(answer, nonce)) {
            let now = time + elapsed / 2;
            return Ok(match now.duration_since(wall) {
                Ok(later) => millis(later),
                Err(earlier) => -millis(earlier.duration()),
            });
        }
    }
}

/// When the server sent `answer`. `None` if it isn't one to the request with that `nonce`, or the server says that it doesn't
/// know the time itself.
fn read(answer: &[u8], nonce: [u8; 8]) -> Option<SystemTime> {
    let answer = answer.get(..PACKET)?;
    let (leap, mode, stratum) = (answer[0] >> 6, answer[0] & 7, answer[1]);
    // A stratum of 0 is a refusal, and of 16 a server that isn't synchronized, as a leap of 3 is.
    if mode != 4 || leap == 3 || !(1..=15).contains(&stratum) || answer[24..32] != nonce {
        return None;
    }
    let number = |at: usize| -> Option<u64> {
        let bytes = <[u8; 4]>::try_from(answer.get(at..at + 4)?).ok()?;
        Some(u32::from_be_bytes(bytes).into())
    };
    let (seconds, fraction) = (number(40)?, number(44)?);
    // The count starts again in 2036, and then has its highest bit clear for as long as this has been set before.
    let seconds = if seconds >> 31 == 1 {
        seconds
    } else {
        seconds + (1 << 32)
    };
    let since_epoch =
        Duration::from_secs(seconds.checked_sub(TO_UNIX_SECS)?) + Duration::from_millis((fraction * 1000) >> 32);
    let time = UNIX_EPOCH + since_epoch;
    (EARLIEST_POSSIBLE..LATEST_POSSIBLE)
        .contains(&since_epoch)
        .then_some(time)
}
