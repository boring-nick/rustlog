//! Per-client rate limit, kept in Redis so it holds across restarts and across
//! instances.
//!
//! A client may make `max_requests` requests per `window_seconds`. Going over
//! that is answered with a 429, without touching ClickHouse, until the window
//! ends. With `ban_seconds` set, the client is banned instead, for the next
//! entry of it; offenses are remembered for `strike_memory_seconds`.
//!
//! If Redis is down or slow, requests are let through: logs stay up and the
//! limit comes back with Redis.

use crate::config::RateLimitConfig;
use anyhow::{bail, Context};
use axum::{
    extract::{ConnectInfo, Request, State},
    http::{header::RETRY_AFTER, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use redis::{aio::ConnectionManager, Script};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::OnceCell;
use tracing::{error, info, warn};

/// KEYS: ban, request count, strikes (all for one client)
/// ARGV: window ms, max requests, strike memory s, ban ms for strike 1, 2, ... (none for no bans)
/// Returns {allowed, retry after ms, strikes, limited or banned by this request}
const CHECK_SCRIPT: &str = r#"
local banned_for = redis.call('PTTL', KEYS[1])
if banned_for > 0 then
  return {0, banned_for, tonumber(redis.call('GET', KEYS[1]) or '0'), 0}
end

local count = redis.call('INCR', KEYS[2])
if count == 1 then
  redis.call('PEXPIRE', KEYS[2], ARGV[1])
end
local max = tonumber(ARGV[2])
if count <= max then
  return {1, 0, 0, 0}
end

local steps = #ARGV - 3
if steps == 0 then
  return {0, redis.call('PTTL', KEYS[2]), 0, count == max + 1 and 1 or 0}
end

local strikes = redis.call('INCR', KEYS[3])
redis.call('EXPIRE', KEYS[3], ARGV[3])
local step = strikes
if step > steps then
  step = steps
end
local ban = tonumber(ARGV[3 + step])
redis.call('SET', KEYS[1], strikes, 'PX', ban)
redis.call('DEL', KEYS[2])
return {0, ban, strikes, 1}
"#;

#[derive(Clone)]
pub struct RateLimiter {
    inner: Arc<Inner>,
}

struct Inner {
    conn: OnceCell<ConnectionManager>,
    script: Script,
    config: RateLimitConfig,
    allowlist: Vec<Cidr>,
    admin_api_key: Option<String>,
    ban_ms: Vec<u64>,
}

impl RateLimiter {
    /// Validates the config and starts connecting to Redis in the background.
    pub fn new(config: RateLimitConfig, admin_api_key: Option<String>) -> anyhow::Result<Self> {
        if config.max_requests == 0 {
            bail!("rateLimit.maxRequests must be above 0");
        }
        if config.window_seconds == 0 {
            bail!("rateLimit.windowSeconds must be above 0");
        }
        if config.ban_seconds.contains(&0) {
            bail!("rateLimit.banSeconds must not contain 0, leave it out for no bans");
        }
        if config.ipv6_prefix > 128 {
            bail!("rateLimit.ipv6Prefix must be 128 or less");
        }

        let allowlist = config
            .allowlist
            .iter()
            .map(|entry| Cidr::parse(entry))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let client =
            redis::Client::open(config.redis_url.as_str()).context("Invalid rateLimit.redisUrl")?;

        let inner = Arc::new(Inner {
            conn: OnceCell::new(),
            script: Script::new(CHECK_SCRIPT),
            ban_ms: config.ban_seconds.iter().map(|s| s * 1000).collect(),
            allowlist,
            admin_api_key,
            config,
        });

        let connecting = inner.clone();
        tokio::spawn(async move {
            loop {
                let attempt = tokio::time::timeout(
                    Duration::from_secs(10),
                    ConnectionManager::new(client.clone()),
                )
                .await;
                match attempt {
                    Ok(Ok(conn)) => {
                        let _ = connecting.conn.set(conn);
                        info!("Rate limiter connected to Redis");
                        break;
                    }
                    Ok(Err(err)) => {
                        error!("Rate limiter could not connect to Redis, requests are not limited: {err}");
                    }
                    Err(_) => {
                        error!(
                            "Rate limiter timed out connecting to Redis, requests are not limited"
                        );
                    }
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });

        Ok(Self { inner })
    }

    fn is_exempt(&self, request: &Request) -> bool {
        let path = request.uri().path();
        if self
            .inner
            .config
            .exempt_paths
            .iter()
            .any(|prefix| path.starts_with(prefix.as_str()))
        {
            return true;
        }

        match &self.inner.admin_api_key {
            Some(key) => {
                request
                    .headers()
                    .get("X-Api-Key")
                    .and_then(|value| value.to_str().ok())
                    == Some(key.as_str())
            }
            None => false,
        }
    }

    fn client_ip(&self, request: &Request) -> Option<IpAddr> {
        if self.inner.config.trust_cloudflare {
            let header_ip = request
                .headers()
                .get("CF-Connecting-IP")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<IpAddr>().ok());
            if let Some(ip) = header_ip {
                return Some(ip.to_canonical());
            }
        }

        request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|info| info.0.ip().to_canonical())
    }

    /// The Redis key part for a client: the address itself, or its network
    /// for IPv6.
    fn bucket(&self, ip: IpAddr) -> String {
        match ip {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => {
                let prefix = self.inner.config.ipv6_prefix;
                let masked = u128::from(v6) & prefix_mask(prefix);
                format!("{}/{prefix}", std::net::Ipv6Addr::from(masked))
            }
        }
    }

    async fn check(&self, bucket: &str) -> Option<Verdict> {
        let mut conn = self.inner.conn.get()?.clone();
        let config = &self.inner.config;
        // The hash tag keeps one client's keys in one slot on Redis Cluster
        let base = format!("{}:{{{bucket}}}", config.key_prefix);

        let mut invocation = self.inner.script.prepare_invoke();
        invocation
            .key(format!("{base}:ban"))
            .key(format!("{base}:count"))
            .key(format!("{base}:strikes"))
            .arg(config.window_seconds * 1000)
            .arg(config.max_requests)
            .arg(config.strike_memory_seconds);
        for ban in &self.inner.ban_ms {
            invocation.arg(*ban);
        }

        let timeout = Duration::from_millis(config.redis_timeout_ms);
        match tokio::time::timeout(timeout, invocation.invoke_async::<Vec<i64>>(&mut conn)).await {
            Ok(Ok(result)) if result.len() == 4 => Some(Verdict {
                allowed: result[0] == 1,
                retry_after_ms: result[1].max(0) as u64,
                strikes: result[2],
                first: result[3] == 1,
            }),
            Ok(Ok(result)) => {
                error!("Rate limit script answered {result:?}");
                None
            }
            Ok(Err(err)) => {
                warn!("Rate limit check failed, letting the request through: {err}");
                None
            }
            Err(_) => {
                warn!("Rate limit check timed out, letting the request through");
                None
            }
        }
    }
}

struct Verdict {
    allowed: bool,
    retry_after_ms: u64,
    strikes: i64,
    /// This request is the one that went over the limit
    first: bool,
}

pub async fn rate_limit(
    State(limiter): State<RateLimiter>,
    request: Request,
    next: Next,
) -> Response {
    if limiter.is_exempt(&request) {
        return next.run(request).await;
    }

    let Some(ip) = limiter.client_ip(&request) else {
        return next.run(request).await;
    };
    if limiter.inner.allowlist.iter().any(|cidr| cidr.contains(ip)) {
        return next.run(request).await;
    }

    let bucket = limiter.bucket(ip);
    match limiter.check(&bucket).await {
        Some(verdict) if !verdict.allowed => {
            let retry_after = verdict.retry_after_ms.div_ceil(1000).max(1);
            if verdict.first {
                let path = request.uri().path();
                if verdict.strikes > 0 {
                    warn!(
                        "Banned {bucket} for {retry_after}s (offense {}) after going over the rate limit on {path}",
                        verdict.strikes
                    );
                } else {
                    warn!(
                        "{bucket} went over the rate limit on {path}, limited for {retry_after}s"
                    );
                }
            }
            (
                StatusCode::TOO_MANY_REQUESTS,
                [(RETRY_AFTER, retry_after.to_string())],
                format!(
                    "Too many requests. Try again in {}.",
                    format_duration(retry_after)
                ),
            )
                .into_response()
        }
        _ => next.run(request).await,
    }
}

fn format_duration(seconds: u64) -> String {
    let (amount, unit) = match seconds {
        s if s >= 86_400 => (s.div_ceil(86_400), "day"),
        s if s >= 3_600 => (s.div_ceil(3_600), "hour"),
        s if s >= 60 => (s.div_ceil(60), "minute"),
        s => (s, "second"),
    };
    if amount == 1 {
        format!("1 {unit}")
    } else {
        format!("{amount} {unit}s")
    }
}

fn prefix_mask(prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - u32::from(prefix))
    }
}

/// An address or a network in CIDR notation
#[derive(Debug, PartialEq)]
struct Cidr {
    network: IpAddr,
    prefix: u8,
}

impl Cidr {
    fn parse(value: &str) -> anyhow::Result<Self> {
        let (address, prefix) = match value.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (value, None),
        };
        let network = address
            .trim()
            .parse::<IpAddr>()
            .with_context(|| format!("Invalid address in rateLimit.allowlist: {value}"))?
            .to_canonical();
        let max = if network.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(prefix) => prefix
                .trim()
                .parse::<u8>()
                .ok()
                .filter(|prefix| *prefix <= max)
                .with_context(|| format!("Invalid prefix in rateLimit.allowlist: {value}"))?,
            None => max,
        };
        Ok(Self { network, prefix })
    }

    fn contains(&self, ip: IpAddr) -> bool {
        match (self.network, ip) {
            (IpAddr::V4(network), IpAddr::V4(ip)) => {
                let mask = if self.prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - u32::from(self.prefix))
                };
                u32::from(network) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(ip)) => {
                let mask = prefix_mask(self.prefix);
                u128::from(network) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cidr_matches() {
        let single = Cidr::parse("2a06:98c0:3600::103").unwrap();
        assert!(single.contains("2a06:98c0:3600::103".parse().unwrap()));
        assert!(!single.contains("2a06:98c0:3600::104".parse().unwrap()));

        let v4 = Cidr::parse("10.0.0.0/8").unwrap();
        assert!(v4.contains("10.20.30.40".parse().unwrap()));
        assert!(!v4.contains("11.0.0.1".parse().unwrap()));

        let mapped = Cidr::parse("::ffff:1.2.3.4").unwrap();
        assert!(mapped.contains("1.2.3.4".parse().unwrap()));

        assert!(Cidr::parse("10.0.0.0/33").is_err());
        assert!(Cidr::parse("nope").is_err());
    }

    #[test]
    fn durations_read_naturally() {
        assert_eq!(format_duration(1), "1 second");
        assert_eq!(format_duration(90), "2 minutes");
        assert_eq!(format_duration(3_600), "1 hour");
        assert_eq!(format_duration(604_800), "7 days");
    }

    #[test]
    fn ipv6_mask() {
        let ip: std::net::Ipv6Addr = "2001:db8:1:2:3:4:5:6".parse().unwrap();
        let masked = std::net::Ipv6Addr::from(u128::from(ip) & prefix_mask(64));
        assert_eq!(masked.to_string(), "2001:db8:1:2::");
    }
}
