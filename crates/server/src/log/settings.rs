//! Where the logs are and what they are called.

use std::ffi::OsStr;
use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::builder::TypedValueParser;
use clap::error::ErrorKind;
use rustls::ClientConfig;

use super::{Error, RETENTION, Result, memory, tls};
use crate::size::parse_size;

/// The options of the server that are about the log.
#[derive(Debug, clap::Args)]
#[command(next_help_heading = "Invalidation log")]
pub struct Args {
    /// Where servers tell each other which keys changed: nats://host:4222,... or
    /// kafka://host:9092,..., or with TLS nats+tls:// or kafka+tls://. Needed with
    /// more than one zone, and for snapshots with more than one server.
    #[arg(
        long = "log",
        env = "OXICACHE_LOG",
        value_name = "URL",
        requires = "log_seed",
        value_parser = Untold(|s| s.parse::<Address>().map_err(|e| e.to_string()))
    )]
    log: Option<Address>,
    /// What keys are hashed with: 16 hexadecimal digits, drawn at random, the same
    /// for every server and known to nobody else
    #[arg(
        long,
        env = "OXICACHE_LOG_SEED",
        hide_env_values = true,
        value_name = "HEX",
        requires = "log",
        value_parser = Untold(parse_seed)
    )]
    log_seed: Option<u64>,
    /// What the names of the streams or topics start with. A new seed needs another.
    #[arg(long, env = "OXICACHE_LOG_PREFIX", default_value = "oxicache")]
    log_prefix: String,
    /// On how many brokers a log is kept that this server creates
    #[arg(long, env = "OXICACHE_LOG_REPLICAS", default_value = "3")]
    log_replicas: NonZeroUsize,
    /// Memory for what the log could not take yet, e.g. 64M: about 16 bytes a key
    #[arg(long, env = "OXICACHE_LOG_QUEUE", default_value = "64M", value_parser = parse_size)]
    log_queue: NonZeroUsize,
    /// User name at the broker
    #[arg(long, env = "OXICACHE_LOG_USER", requires_all = ["log", "log_password"])]
    log_user: Option<String>,
    /// Password at the broker
    #[arg(
        long,
        env = "OXICACHE_LOG_PASSWORD",
        hide_env_values = true,
        requires = "log_user"
    )]
    log_password: Option<String>,
    /// How Kafka is shown the password
    #[arg(long, env = "OXICACHE_LOG_SASL", value_enum, default_value_t)]
    log_sasl: Sasl,
    /// NATS credentials file (JWT and key), in place of a user and a password
    #[arg(
        long,
        env = "OXICACHE_LOG_CREDENTIALS",
        value_name = "FILE",
        requires = "log",
        conflicts_with = "log_user"
    )]
    log_credentials: Option<PathBuf>,
    /// PEM file with the certificates to trust, in place of the system's
    #[arg(long, env = "OXICACHE_LOG_CA", value_name = "FILE", requires = "log")]
    log_ca: Option<PathBuf>,
    /// PEM file with a certificate and its key to show to the broker
    #[arg(long, env = "OXICACHE_LOG_CERT", value_name = "FILE", requires = "log")]
    log_cert: Option<PathBuf>,
}

impl Args {
    /// The settings, and the seed to hash keys with; `None` without a log. Reads the
    /// files that are named.
    pub fn read(&self) -> Result<Option<(Settings, u64)>> {
        let (Some(address), Some(seed)) = (&self.log, self.log_seed) else {
            return Ok(None);
        };
        let setup = |e: String| Error::Setup(e);
        let tls = match address.tls {
            true => Some(tls::client(
                self.log_ca.as_deref(),
                self.log_cert.as_deref(),
            )?),
            false if self.log_ca.is_some() || self.log_cert.is_some() => {
                return Err(setup(
                    "--log-ca and --log-cert are for TLS: nats+tls:// or kafka+tls://".into(),
                ));
            }
            false => None,
        };
        let credentials = |path: &Path| {
            let file = std::fs::read_to_string(path);
            file.map_err(|e| setup(format!("--log-credentials: {}: {e}", path.display())))
        };
        let login = match (&self.log_user, &self.log_password, &self.log_credentials) {
            (Some(user), Some(password), _) => Some(Login::Password {
                user: user.clone(),
                password: password.clone(),
                sasl: self.log_sasl,
            }),
            (_, _, Some(_)) if address.kafka => {
                return Err(setup("--log-credentials are for NATS".into()));
            }
            (_, _, Some(path)) => Some(Login::Credentials(credentials(path)?)),
            _ => None,
        };
        let cluster = Cluster {
            servers: address.servers.clone(),
            tls,
            login,
        };
        let settings = Settings {
            broker: match address.kafka {
                true => Broker::Kafka(cluster),
                false => Broker::Nats(cluster),
            },
            prefix: self.log_prefix.clone(),
            replicas: self.log_replicas.get(),
            queue: self.log_queue.get(),
            retention: RETENTION,
        };
        Ok(Some((settings, seed)))
    }
}

/// Refuses a value without showing it, as clap would: a seed with a line's end
/// behind it is still the seed, and an address may have a password in it.
#[derive(Clone)]
struct Untold<T>(fn(&str) -> Result<T, String>);

impl<T: Clone + Send + Sync + 'static> TypedValueParser for Untold<T> {
    type Value = T;

    fn parse_ref(
        &self,
        cmd: &clap::Command,
        arg: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<T, clap::Error> {
        let value = value.to_str().ok_or_else(|| "not UTF-8".to_string());
        value.and_then(self.0).map_err(|e| {
            let arg = arg.map(|a| format!(" for '{a}'")).unwrap_or_default();
            let what = format!("invalid value{arg}: {e}\n");
            clap::Error::raw(ErrorKind::ValueValidation, what).with_cmd(cmd)
        })
    }
}

fn parse_seed(s: &str) -> Result<u64, String> {
    let digits = s.len() == 16 && s.bytes().all(|b| b.is_ascii_hexdigit());
    let seed = digits.then(|| u64::from_str_radix(s, 16).ok()).flatten();
    seed.ok_or_else(|| "a seed is 16 hexadecimal digits, as `openssl rand -hex 8` gives".into())
}

/// How a server uses the invalidation log. All servers of a cluster need the same,
/// and hash keys with the same seed.
#[derive(Clone, Debug)]
pub struct Settings {
    pub broker: Broker,
    /// What the names of the logs start with.
    pub prefix: String,
    /// On how many brokers logs are kept that this server creates.
    pub replicas: usize,
    /// Memory for entries not sent yet, in bytes.
    pub queue: usize,
    /// How long entries are kept: [`RETENTION`](super::RETENTION), or less in
    /// tests.
    pub retention: Duration,
}

/// What the logs are kept in.
#[derive(Clone, Debug)]
pub enum Broker {
    Nats(Cluster),
    Kafka(Cluster),
    /// Within this process, for tests.
    Memory(memory::Broker),
}

/// How to connect to the brokers.
#[derive(Clone, Debug)]
pub struct Cluster {
    /// `host:port` of some of them; they name the others.
    pub servers: Vec<String>,
    pub tls: Option<Arc<ClientConfig>>,
    pub login: Option<Login>,
}

/// What the brokers know this server by.
#[derive(Clone)]
pub enum Login {
    Password {
        user: String,
        password: String,
        /// With Kafka, how that is shown.
        sasl: Sasl,
    },
    /// The contents of a NATS credentials file.
    Credentials(String),
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Login(..)")
    }
}

/// How a password is shown to Kafka.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum Sasl {
    /// As it is: for a connection with TLS.
    Plain,
    #[value(name = "scram-sha-256")]
    ScramSha256,
    #[default]
    #[value(name = "scram-sha-512")]
    ScramSha512,
}

/// A `--log` address: what kind of broker, whether with TLS, and where.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Address {
    pub kafka: bool,
    pub tls: bool,
    pub servers: Vec<String>,
}

impl std::str::FromStr for Address {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let wrong = |why: &str| {
            Err(Error::Setup(format!(
                "{why}: give nats://host:port,... or kafka://host:port,..., and nats+tls:// or \
                 kafka+tls:// to use TLS"
            )))
        };
        let Some((scheme, rest)) = s.split_once("://") else {
            return wrong("no scheme");
        };
        let (kafka, tls, port) = match scheme {
            "nats" => (false, false, 4222),
            "nats+tls" => (false, true, 4222),
            "kafka" => (true, false, 9092),
            "kafka+tls" => (true, true, 9092),
            _ => return wrong("unknown scheme"),
        };
        let mut servers = Vec::new();
        for server in rest.trim_end_matches('/').split(',') {
            let server = server.trim();
            // An IPv6 address is in brackets, and only there has other colons.
            let (host, given) = match server.rsplit_once(':') {
                Some((host, p)) if !server.ends_with(']') => (host, p.parse::<u16>().ok()),
                _ => (server, Some(port)),
            };
            let bare = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
            if bare.is_none() && host.contains(':')
                || host.is_empty()
                || host.contains(['/', '@', '?', '#'])
            {
                return wrong("not a list of servers");
            }
            let Some(port) = given.filter(|p| *p > 0) else {
                return wrong("not a port");
            };
            servers.push(format!("{host}:{port}"));
        }
        Ok(Self {
            kafka,
            tls,
            servers,
        })
    }
}

impl Broker {
    /// One word for it.
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::Nats(_) => "nats",
            Self::Kafka(_) => "kafka",
            Self::Memory(_) => "memory",
        }
    }
}

/// The most characters of a log's name: Kafka takes 249.
const MAX_NAME: usize = 249;

/// What the logs are called: `<prefix>-general`, `<prefix>-zone-<zone>` and
/// `<prefix>-state-<zone>`.
#[derive(Clone, Debug)]
pub struct Names {
    pub prefix: String,
    /// As its clients know it.
    pub zone: String,
    /// As it is part of names here.
    pub escaped: String,
}

impl Names {
    pub fn new(prefix: &str, zone: &str) -> Result<Self> {
        if prefix.is_empty()
            || !prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(Error::Setup(format!(
                "{prefix:?} cannot start the names of logs (--log-prefix): letters, digits, '-' and '_'"
            )));
        }
        // No broker takes all that a zone may have: letters, digits and '-' stay,
        // and anything else is its code, so that no two zones are one.
        let mut escaped = String::new();
        for b in zone.bytes() {
            if b.is_ascii_alphanumeric() || b == b'-' {
                escaped.push(char::from(b));
            } else {
                let _ = write!(escaped, "_{b:02x}");
            }
        }
        let names = Self {
            prefix: prefix.into(),
            zone: zone.into(),
            escaped,
        };
        if names.of(super::Of::State).len() > MAX_NAME {
            return Err(Error::Setup(format!(
                "the zone's name and --log-prefix are too long together: the names of logs have \
                 at most {MAX_NAME} characters"
            )));
        }
        Ok(names)
    }

    /// The name of a log.
    pub(super) fn of(&self, of: super::Of) -> String {
        let Self {
            prefix, escaped, ..
        } = self;
        match of {
            super::Of::Keys(super::To::General) => format!("{prefix}-general"),
            of => format!("{prefix}-{of}-{escaped}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Of, To};
    use super::*;

    #[test]
    fn addresses() {
        let parse = |s: &str| s.parse::<Address>();
        let a = parse("nats://a, b:1,[::1],[::2]:3/").unwrap();
        assert_eq!((a.kafka, a.tls), (false, false));
        assert_eq!(a.servers, ["a:4222", "b:1", "[::1]:4222", "[::2]:3"]);
        let a = parse("kafka+tls://k.example:9093").unwrap();
        assert_eq!((a.kafka, a.tls), (true, true));
        assert_eq!(a.servers, ["k.example:9093"]);
        assert_eq!(parse("kafka://k").unwrap().servers, ["k:9092"]);
        assert!(parse("nats+tls://k").unwrap().tls);
        for bad in [
            "",
            "a:4222",
            "http://a",
            "nats://",
            "nats://a,",
            "nats://a:0",
            "nats://a:b",
            "nats://a:65536",
            "nats://::1",
            "nats://user@a",
            "nats://a/b",
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn seeds() {
        assert_eq!(parse_seed("0123456789abcDEF"), Ok(0x0123_4567_89ab_cdef));
        for bad in [
            "",
            "1",
            "0123456789abcdeg",
            "+123456789abcdef",
            "0123456789abcdef0",
        ] {
            assert!(parse_seed(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn no_two_zones_have_the_same_logs() {
        let of = |zone| Names::new("oxi", zone).unwrap().of(Of::Keys(To::Zone));
        assert_eq!(of("eu-west-1a"), "oxi-zone-eu-west-1a");
        assert_eq!(of("rack:1/2"), "oxi-zone-rack_3a1_2f2");
        assert_ne!(of("a_3a"), of("a:"));
        let names = Names::new("oxi", "a").unwrap();
        assert_eq!(names.of(Of::Keys(To::General)), "oxi-general");
        assert_eq!(names.of(Of::State), "oxi-state-a");
        for prefix in ["", "a.b", "a b", "ü"] {
            assert!(Names::new(prefix, "a").is_err(), "{prefix:?}");
        }
        assert!(Names::new("oxi", &"a".repeat(239)).is_ok());
        assert!(Names::new("oxi", &"a".repeat(240)).is_err());
    }
}
