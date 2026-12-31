//! The logs in NATS JetStream, 2.11 or later: a stream each.
//!
//! A stream republishes what is written to it, which reaches every subscriber
//! without the broker keeping track of any, and may miss some. What was missed is
//! asked for ([`Reader::fetch`]): the entries are numbered, a number that was
//! skipped shows at once, and the newest one every second.
//!
//! A connection is used once. The client would connect again by itself, and hand
//! on what comes over the new connection before anyone has looked at what was
//! missed in between.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use async_nats::header::HeaderMap;
use async_nats::{Client, ConnectErrorKind, ConnectOptions, Event, Message, Subscriber};
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt as _, StreamExt as _};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tracing::{error, info};

use super::entry::{Mark, Stamp, State, nanos};
use super::outbox::{MOST_BYTES, To};
use super::settings::{Cluster, Login, Names, Settings};
use super::{Error, Of, Provider, Reading, Result, Session, Standing};

/// A connection that brings nothing for two of these is lost.
const PING: Duration = Duration::from_secs(1);
/// For the broker to answer.
const ANSWER: Duration = Duration::from_secs(5);
/// How often one is asked for a stream until it does. While that has no leader, for
/// 4 to 9 s after a broker died, the question is lost.
const AGAIN: Duration = Duration::from_secs(1);
/// From when a connection is lost until the client would have another: by then nobody
/// uses it any more, and it ends. Until then it keeps its socket.
const OVER: Duration = Duration::from_secs(60);
/// The longest a server takes to notice that the broker removed an "away", for
/// which that leaves an entry behind.
const MARKER_TTL: Duration = Duration::from_secs(60);
/// The most asked for at once.
const BATCH: usize = 1000;
const BATCH_BYTES: usize = 4 << 20;
/// The most taken from a subscription before what it said is used.
const RUN: usize = 1000;

fn broker(e: impl std::fmt::Display) -> Error {
    Error::Broker(e.to_string())
}

fn unreadable(what: &str) -> Error {
    Error::Broker(format!("{what} from the broker cannot be read"))
}

/// The logs of one server's zone in NATS.
pub struct Nats<'a> {
    at: &'a Cluster,
    names: &'a Names,
    settings: &'a Settings,
    stamp: Stamp,
}

impl<'a> Nats<'a> {
    pub fn new(at: &'a Cluster, names: &'a Names, settings: &'a Settings, stamp: Stamp) -> Self {
        Self {
            at,
            names,
            settings,
            stamp,
        }
    }

    /// How a log's stream is to be set up, as far as it matters.
    fn config(&self, of: Of) -> Value {
        let subject = subject(self.names, of);
        let (written, told) = match of {
            Of::Keys(_) => (subject.clone(), live(&subject)),
            Of::State => (
                format!("{subject}.*"),
                format!("{}.{{{{wildcard(1)}}}}", live(&subject)),
            ),
        };
        let mut config = json!({
            "name": self.names.of(of),
            "subjects": [written],
            "retention": "limits",
            // By age, and by nothing else.
            "max_age": nanos(self.settings.retention),
            "max_msgs": -1,
            "max_bytes": -1,
            "max_msgs_per_subject": -1,
            "max_msg_size": -1,
            "republish": { "src": written, "dest": told },
            // For `$JS.API.DIRECT.GET`.
            "allow_direct": true,
        });
        if of == Of::State {
            config["max_msgs_per_subject"] = json!(1);
            // The broker says so when an entry expired. It has to be gone before
            // the entries are that may have followed it.
            config["allow_msg_ttl"] = json!(true);
            config["subject_delete_marker_ttl"] = json!(nanos(MARKER_TTL));
        }
        config
    }

    /// Create the stream of a log if there is none, and see that it is as it has to
    /// be.
    async fn prepare(&self, conn: &Conn, of: Of) -> Result<()> {
        let want = self.config(of);
        let name = self.names.of(of);
        let info: Info = match conn.info(&name).await? {
            Some(info) => info,
            None => {
                let mut config = want.clone();
                config["num_replicas"] = json!(self.settings.replicas);
                config["storage"] = json!("file");
                config["discard"] = json!("old");
                info!(log = name, "creating a log");
                match conn.ask(&format!("STREAM.CREATE.{name}"), &config).await? {
                    Ok(info) => info,
                    // Another server was faster.
                    Err(e) if e.err_code == EXISTS => {
                        let info = conn.info(&name).await?;
                        info.ok_or_else(|| broker("a stream comes and goes"))?
                    }
                    Err(e) => return Err(e.into_error(&name)),
                }
            }
        };
        let mut wrong: Vec<String> = Vec::new();
        for (key, want) in want.as_object().expect("an object") {
            let is = info.config.get(key).unwrap_or(&Value::Null);
            // What is left out is off.
            let same = match want {
                Value::Number(n) if n.as_i64() == Some(-1) => {
                    is.as_i64().is_none_or(|n| n == -1 || n == 0)
                }
                want => is == want,
            };
            if !same {
                wrong.push(format!("{key} is {is} and has to be {want}"));
            }
        }
        for key in ["mirror", "sources", "no_ack", "sealed", "subject_transform"] {
            let is = info.config.get(key).unwrap_or(&Value::Null);
            if !matches!(is, Value::Null | Value::Bool(false)) {
                wrong.push(format!("{key} is {is} and must not be set"));
            }
        }
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(Error::Setup(format!(
                "the stream {name} cannot be the {of} log: {}. Delete it for a server to create \
                 it, or choose another --log-prefix",
                wrong.join("; ")
            )))
        }
    }
}

/// What is written to a log has this subject, and in the state log one below it.
fn subject(names: &Names, of: Of) -> String {
    let Names {
        prefix, escaped, ..
    } = names;
    match of {
        Of::Keys(To::General) => format!("{prefix}.log.general"),
        of => format!("{prefix}.log.{of}.{escaped}"),
    }
}

/// Where the stream repeats what was written to `subject`.
fn live(subject: &str) -> String {
    subject.replacen(".log.", ".live.", 1)
}

impl Provider for Nats<'_> {
    type Session = Conn;
    const EXPIRES: bool = true;

    async fn connect(&self) -> Result<Conn> {
        // Set once connected: from then on there is no other attempt in time.
        let once = Arc::new(AtomicBool::new(false));
        let done = once.clone();
        let (gone, lost) = tokio::sync::watch::channel(false);
        let mut options = ConnectOptions::new()
            .name("oxicache")
            .ping_interval(PING)
            .connection_timeout(Duration::from_secs(3))
            .request_timeout(Some(ANSWER))
            .reconnect_delay_callback(move |_| match done.load(Relaxed) {
                true => OVER,
                false => Duration::ZERO,
            })
            .event_callback(move |e| {
                match e {
                    Event::Disconnected | Event::Closed => {
                        gone.send_replace(true);
                    }
                    // Such as a subject it may not write to.
                    Event::ServerError(e) => error!("NATS: {e}"),
                    _ => {}
                }
                std::future::ready(())
            });
        if let Some(tls) = &self.at.tls {
            options = options
                .require_tls(true)
                .tls_client_config(tls.as_ref().clone());
        }
        options = match &self.at.login {
            None => options,
            Some(Login::Password { user, password, .. }) => {
                options.user_and_password(user.clone(), password.clone())
            }
            Some(Login::Credentials(file)) => options
                .credentials(file)
                .map_err(|e| Error::Setup(format!("--log-credentials: {e}")))?,
        };
        let servers = self.at.servers.iter();
        let servers = servers
            .map(|s| format!("nats://{s}").parse())
            .collect::<Result<Vec<async_nats::ServerAddr>, _>>()
            .map_err(|e| Error::Setup(format!("--log: {e}")))?;
        let client = options.connect(servers).await.map_err(|e| match e.kind() {
            ConnectErrorKind::Authentication | ConnectErrorKind::AuthorizationViolation => {
                Error::Setup(format!("the broker refuses this server: {e}"))
            }
            _ => broker(e),
        })?;
        once.store(true, Relaxed);
        let (takes, most) = (client.server_info().max_payload, Stamp::LEN + MOST_BYTES);
        if takes < most {
            return Err(Error::Setup(format!(
                "the broker takes messages of {takes} bytes (max_payload), and has to take {most}"
            )));
        }
        let conn = Conn {
            client,
            names: self.names.clone(),
            stamp: self.stamp,
            lost,
        };
        for of in Of::ALL {
            self.prepare(&conn, of).await?;
        }
        Ok(conn)
    }
}

/// `err_code` of a stream that is not there, and of one that is.
const NO_STREAM: u64 = 10059;
const EXISTS: u64 = 10058;
/// Of a message that is not there.
const NO_MESSAGE: u64 = 10037;

/// What the API answers.
#[derive(Deserialize)]
struct Reply {
    error: Option<ApiError>,
    #[serde(flatten)]
    rest: Value,
}

#[derive(Deserialize)]
struct ApiError {
    #[serde(default)]
    err_code: u64,
    #[serde(default)]
    description: String,
}

impl ApiError {
    fn into_error(self, what: &str) -> Error {
        let Self {
            err_code,
            description,
        } = self;
        match err_code {
            // Replicas without a cluster, and more than a stream can have.
            10074 | 10113 => Error::Setup(format!("{what}: {description} (--log-replicas)")),
            _ => Error::Broker(format!("{what}: {description} ({err_code})")),
        }
    }
}

#[derive(Deserialize)]
struct Info {
    config: Value,
    state: StreamState,
}

#[derive(Deserialize)]
struct StreamState {
    messages: u64,
    first_seq: u64,
    last_seq: u64,
    last_ts: String,
}

/// A message as the API gives it.
#[derive(Deserialize)]
struct Stored {
    message: StoredMessage,
}

#[derive(Deserialize)]
struct StoredMessage {
    subject: String,
    seq: u64,
    time: String,
    #[serde(default)]
    hdrs: String,
    #[serde(default)]
    data: String,
}

/// One connection.
#[derive(Clone)]
pub struct Conn {
    client: Client,
    names: Names,
    stamp: Stamp,
    lost: tokio::sync::watch::Receiver<bool>,
}

impl Conn {
    async fn request(&self, subject: String, payload: Vec<u8>) -> Result<Message> {
        let reply = self.client.request(subject, payload.into());
        reply.await.map_err(|e| match e.kind() {
            async_nats::RequestErrorKind::TimedOut => Error::Timeout,
            _ => broker(e),
        })
    }

    /// Ask the API: the outer error is that there was no answer.
    async fn ask<T: DeserializeOwned>(
        &self,
        what: &str,
        with: &Value,
    ) -> Result<Result<T, ApiError>> {
        let with = serde_json::to_vec(with).expect("a value is JSON");
        let reply = self.request(format!("$JS.API.{what}"), with).await?;
        let reply: Reply =
            serde_json::from_slice(&reply.payload).map_err(|_| unreadable("an answer"))?;
        match reply.error {
            Some(e) => Ok(Err(e)),
            None => serde_json::from_value(reply.rest)
                .map(Ok)
                .map_err(|_| unreadable("an answer")),
        }
    }

    /// How the stream is, as its leader knows; `None` if there is none.
    async fn info(&self, stream: &str) -> Result<Option<Info>> {
        let (what, with) = (format!("STREAM.INFO.{stream}"), json!({}));
        let mut asked = FuturesUnordered::new();
        let answer = loop {
            asked.push(self.ask(&what, &with));
            if let Ok(Some(answer)) = timeout(AGAIN, asked.next()).await {
                break answer?;
            }
        };
        match answer {
            Ok(info) => Ok(Some(info)),
            Err(e) if e.err_code == NO_STREAM => Ok(None),
            Err(e) => Err(e.into_error(stream)),
        }
    }

    /// A message of the stream, as its leader knows.
    async fn message(&self, stream: &str, which: &Value) -> Result<Option<Entry>> {
        let what = format!("STREAM.MSG.GET.{stream}");
        match self.ask::<Stored>(&what, which).await? {
            Ok(m) => Entry::stored(m.message).map(Some),
            Err(e) if e.err_code == NO_MESSAGE => Ok(None),
            Err(e) => Err(e.into_error(stream)),
        }
    }

    /// Write `body`, and return once most of the brokers have it.
    async fn write(&self, subject: String, body: Vec<u8>) -> Result<()> {
        let ack = self.request(subject.clone(), body).await?;
        let ack: Reply = serde_json::from_slice(&ack.payload).map_err(|_| unreadable("an ack"))?;
        ack.error.map_or(Ok(()), |e| Err(e.into_error(&subject)))
    }
}

impl Session for Conn {
    type Reading = Reader;

    async fn read(&self, of: Of) -> Result<Reader> {
        let mut told = live(&subject(&self.names, of));
        if of == Of::State {
            told.push_str(".*");
        }
        let live = self.client.subscribe(told).await.map_err(broker)?;
        // The broker knows of it before anything else is asked.
        self.client.flush().await.map_err(broker)?;
        Ok(Reader {
            conn: self.clone(),
            of,
            stream: self.names.of(of),
            live,
            known: 0,
        })
    }

    async fn send(&self, to: To, keys: &[u8]) -> Result<()> {
        let body = [&self.stamp.encode(), keys].concat();
        self.write(subject(&self.names, Of::Keys(to)), body).await
    }

    async fn announce(&self, state: State) -> Result<()> {
        let subject = subject(&self.names, Of::State);
        let mut body = self.stamp.encode().to_vec();
        body.extend(state.encode());
        self.write(format!("{subject}.{:016x}", self.stamp.writer), body)
            .await
    }

    async fn last(&self, of: Of) -> Result<Option<Vec<u8>>> {
        let newest = json!({ "last_by_subj": ">" });
        let entry = self.message(&self.names.of(of), &newest).await?;
        Ok(entry.map(|e| e.body().to_vec()))
    }

    async fn lost(&self) -> Error {
        let _ = self.lost.clone().wait_for(|lost| *lost).await;
        Error::Lost
    }
}

/// An entry of a stream.
struct Entry {
    seq: u64,
    time: u64,
    /// Of a server that has nothing to say any more: what the broker leaves where
    /// an "away" expired.
    expired: Option<u64>,
    body: Bytes,
}

impl Entry {
    /// From what the stream repeats, or a batch.
    fn told(m: Message) -> Result<Self> {
        let header = |name: &str| {
            let headers: Option<&HeaderMap> = m.headers.as_ref();
            headers.and_then(|h| h.get(name)).map(|v| v.as_str())
        };
        let entry = || {
            Some((
                header("Nats-Sequence")?.parse().ok()?,
                time(header("Nats-Time-Stamp")?)?,
                header("Nats-Subject")?,
            ))
        };
        let (seq, time, subject) = entry().ok_or_else(|| unreadable("a message"))?;
        let expired = header("Nats-Marker-Reason").and_then(|_| writer(subject));
        Ok(Self {
            seq,
            time,
            expired,
            body: m.payload,
        })
    }

    fn stored(m: StoredMessage) -> Result<Self> {
        let decode = |s: &str| BASE64_STANDARD.decode(s).ok();
        let entry = || {
            let headers = decode(&m.hdrs)?;
            let marker = b"Nats-Marker-Reason:";
            let expired = headers.windows(marker.len()).any(|w| w == marker);
            Some(Self {
                seq: m.seq,
                time: time(&m.time)?,
                expired: if expired { writer(&m.subject) } else { None },
                body: decode(&m.data)?.into(),
            })
        };
        entry().ok_or_else(|| unreadable("a message"))
    }

    fn body(self) -> Bytes {
        match self.expired {
            Some(writer) => {
                let mut body = Stamp { writer }.encode().to_vec();
                body.extend(State::Expired.encode());
                body.into()
            }
            None => self.body,
        }
    }
}

/// Who writes to this subject of the state log.
fn writer(subject: &str) -> Option<u64> {
    u64::from_str_radix(subject.rsplit('.').next()?, 16).ok()
}

pub struct Reader {
    conn: Conn,
    of: Of,
    stream: String,
    live: Subscriber,
    /// The number of the newest entry known to be there.
    known: u64,
}

impl Reader {
    async fn info(&self) -> Result<StreamState> {
        let info = self.conn.info(&self.stream).await?;
        let info = info.ok_or_else(|| Error::Broker(format!("{} is gone", self.stream)))?;
        Ok(info.state)
    }

    /// When the entry with this number was, if it is there.
    async fn written(&self, seq: u64) -> Result<Option<u64>> {
        let which = json!({ "seq": seq });
        let entry = self.conn.message(&self.stream, &which).await?;
        Ok(entry.map(|e| e.time))
    }

    /// Entries from `mark` on, as any broker has them: some of those that are
    /// known to be there.
    async fn fetch(&self, mark: &mut Mark, sink: &mut impl FnMut(u64, &[u8])) -> Result<bool> {
        let from = mark.next.unwrap_or(1);
        let what = json!({ "seq": from, "batch": BATCH, "max_bytes": BATCH_BYTES });
        let mut take = |mark: &mut Mark, entry: Entry| {
            *mark = Mark::at(entry.seq + 1, entry.time);
            sink(entry.time, &entry.body());
        };
        // Of the state log only the newest entry of each server is there.
        let follows = |mark: &Mark, entry: &Entry| {
            entry.seq == mark.next.unwrap_or(1) || self.of == Of::State
        };
        let mut entries = self.batch(&what).await?;
        while let Some(m) = timeout(ANSWER, entries.next())
            .await
            .map_err(|_| Error::Timeout)?
        {
            // The end, or nothing there.
            if m.status.is_some() {
                break;
            }
            let entry = Entry::told(m)?;
            // Entries expire while this broker goes through them.
            if !follows(mark, &entry) {
                break;
            }
            take(mark, entry);
        }
        let next = mark.next.unwrap_or(1);
        if next > from {
            return Ok(false);
        }
        // This broker is behind, or no longer has the next one. The leader knows what
        // became of it.
        let next_one = json!({ "seq": next, "next_by_subj": ">" });
        match self.conn.message(&self.stream, &next_one).await? {
            Some(entry) if follows(mark, &entry) => take(mark, entry),
            Some(entry) => {
                if self.info().await?.first_seq > next {
                    return Ok(true);
                }
                // Somebody deleted what was in between.
                take(mark, entry);
            }
            // Somebody deleted entries.
            None => {
                sleep(Duration::from_millis(100)).await;
                if self.info().await?.first_seq <= next {
                    *mark = Mark::at(self.known + 1, mark.time);
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Ask any of the brokers that have the stream for several entries.
    async fn batch(&self, what: &Value) -> Result<Subscriber> {
        let client = &self.conn.client;
        let inbox = client.new_inbox();
        let entries = client.subscribe(inbox.clone()).await.map_err(broker)?;
        let subject = format!("$JS.API.DIRECT.GET.{}", self.stream);
        let what = serde_json::to_vec(what).expect("a value is JSON");
        client
            .publish_with_reply(subject, inbox, what.into())
            .await
            .map_err(broker)?;
        Ok(entries)
    }
}

impl Reading for Reader {
    async fn check(&mut self, mark: Mark) -> Result<Standing> {
        let last = mark.next.unwrap_or(1) - 1;
        let log = self.info().await?;
        self.known = log.last_seq;
        if log.last_seq < last {
            return Ok(Standing::Older);
        }
        if log.first_seq > last + 1 {
            return Ok(Standing::Expired);
        }
        // Whether the last entry read is the one that is there, if one is. An empty
        // stream may have forgotten when its last one was written.
        let written = if last == 0 || log.messages == 0 || log.first_seq > last {
            None
        } else if log.last_seq == last {
            Some(time(&log.last_ts).ok_or_else(|| unreadable("a time"))?)
        } else {
            self.written(last).await?
        };
        Ok(if written.is_some_and(|t| t != mark.time) {
            Standing::Older
        } else {
            Standing::Good(log.last_seq + 1)
        })
    }

    async fn find(&mut self, from: u64) -> Result<Mark> {
        loop {
            let log = self.info().await?;
            let last = time(&log.last_ts).unwrap_or(0);
            if log.messages == 0 || last < from {
                return Ok(Mark::at(log.last_seq + 1, last));
            }
            let what = json!({ "start_time": rfc3339(from), "batch": 1 });
            let mut entries = self.batch(&what).await?;
            let m = timeout(ANSWER, entries.next())
                .await
                .map_err(|_| Error::Timeout)?;
            let Some(m) = m.filter(|m| m.status.is_none()) else {
                // This broker is behind.
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let next = Entry::told(m)?.seq;
            let before = match next - 1 {
                0 => None,
                n => self.written(n).await?,
            };
            return Ok(Mark::at(next, before.unwrap_or(0)));
        }
    }

    async fn read(
        &mut self,
        mark: &mut Mark,
        until: Instant,
        sink: &mut impl FnMut(u64, &[u8]),
    ) -> Result<bool> {
        let next = mark.next.unwrap_or(1);
        if self.known >= next {
            return self.fetch(mark, sink).await;
        }
        let Ok(m) = timeout_at(until, self.live.next()).await else {
            return Ok(false);
        };
        let mut told = Some(m.ok_or(Error::Lost)?);
        let mut run = 0;
        while let Some(m) = told {
            let entry = Entry::told(m)?;
            let next = mark.next.unwrap_or(1);
            if entry.seq == next {
                *mark = Mark::at(next + 1, entry.time);
                sink(entry.time, &entry.body());
            } else if entry.seq > next {
                // The others and this one are fetched.
                self.known = self.known.max(entry.seq);
                break;
            } else if entry.time > mark.time {
                // Read before, but written since: the log went back.
                return Ok(true);
            }
            run += 1;
            if run == RUN {
                break;
            }
            // Those that are here already.
            told = self.live.next().now_or_never().flatten();
        }
        Ok(false)
    }
}

/// A time as NATS writes it, `2026-12-28T10:11:12.123456789Z`, in nanoseconds since
/// 1970.
fn time(s: &str) -> Option<u64> {
    let (date, clock) = s.strip_suffix('Z')?.split_once('T')?;
    let mut date = date.splitn(3, '-').map(|n| n.parse::<i64>().ok());
    let (y, m, d) = (date.next()??, date.next()??, date.next()??);
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, "0"));
    let mut clock = clock.splitn(3, ':').map(|n| n.parse::<i64>().ok());
    let (h, min, s) = (clock.next()??, clock.next()??, clock.next()??);
    if !(1..=12).contains(&m) || fraction.len() > 9 {
        return None;
    }
    // Days from the civil date: years start in March, so that a leap day is last.
    let y = if m > 2 { y } else { y - 1 };
    let day = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let days = 365 * y + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400) + day - 719_468;
    let seconds = days * 86_400 + h * 3600 + min * 60 + s;
    let fraction = format!("{fraction:0<9}").parse::<u64>().ok()?;
    // The year 1 stands for no time at all.
    let seconds = u64::try_from(seconds).unwrap_or(0);
    seconds.checked_mul(1_000_000_000)?.checked_add(fraction)
}

/// The other way around.
fn rfc3339(nanos: u64) -> String {
    let (seconds, fraction) = (nanos / 1_000_000_000, nanos % 1_000_000_000);
    let (days, clock) = (seconds / 86_400, seconds % 86_400);
    let days = days + 719_468;
    let era = days / 146_097;
    let of_era = days % 146_097;
    let year = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    format!(
        "{:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{fraction:09}Z",
        era * 400 + year + next,
        clock / 3600,
        clock / 60 % 60,
        clock % 60,
    )
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::ops::RangeInclusive;

    use parking_lot::Mutex;

    use super::*;

    /// What a stream's brokers have, by the numbers of its entries. One was written
    /// each second.
    #[derive(Default)]
    struct Stream {
        /// The one that is asked for batches.
        any: Vec<u64>,
        leader: Vec<u64>,
        first_seq: u64,
        /// How many more questions are lost, as there is no leader yet.
        lost: usize,
    }

    const fn at(seq: u64) -> u64 {
        seq * 1_000_000_000
    }

    impl Stream {
        fn answer(&mut self, subject: &str, asked: &Value) -> Vec<(String, String)> {
            if self.lost > 0 {
                self.lost -= 1;
                return vec![];
            }
            let from = asked["seq"].as_u64().unwrap_or(0);
            let last = self.leader.last().copied().unwrap_or(0);
            if subject.starts_with("$JS.API.DIRECT.GET.") {
                let there = self.any.iter().filter(|&&n| n >= from);
                let head = |n: &u64| {
                    let time = rfc3339(at(*n));
                    format!(
                        "NATS/1.0\r\nNats-Subject: s\r\nNats-Sequence: {n}\r\n\
                         Nats-Time-Stamp: {time}\r\n\r\n"
                    )
                };
                let mut all: Vec<_> = there.map(|n| (head(n), n.to_string())).collect();
                all.push(("NATS/1.0 204 EOB\r\n\r\n".into(), String::new()));
                return all;
            }
            let answer = if subject.starts_with("$JS.API.STREAM.INFO.") {
                json!({ "config": {}, "state": {
                    "messages": self.leader.len(), "first_seq": self.first_seq,
                    "last_seq": last, "last_ts": rfc3339(at(last)),
                }})
            } else {
                assert!(subject.starts_with("$JS.API.STREAM.MSG.GET."), "{subject}");
                let after = !asked["next_by_subj"].is_null();
                let mut there = self.leader.iter();
                match there.find(|&&n| n == from || after && n > from) {
                    Some(n) => json!({ "message": {
                        "subject": "s", "seq": n, "time": rfc3339(at(*n)),
                        "data": BASE64_STANDARD.encode(n.to_string()),
                    }}),
                    None => json!({ "error": { "err_code": NO_MESSAGE } }),
                }
            };
            vec![(String::new(), answer.to_string())]
        }

        /// Answer one client as a broker does.
        fn serve(this: &Mutex<Self>, mut to: TcpStream) -> std::io::Result<()> {
            let mut from = BufReader::new(to.try_clone()?);
            to.write_all(b"INFO {\"headers\":true,\"max_payload\":1048576}\r\n")?;
            let mut inboxes: Vec<(String, String)> = vec![];
            let mut line = String::new();
            while from.read_line(&mut line)? > 0 {
                let words: Vec<_> = line.split_whitespace().collect();
                match words[..] {
                    ["PING"] => to.write_all(b"PONG\r\n")?,
                    ["SUB", inbox, id] => {
                        inboxes.push((inbox.trim_end_matches('*').into(), id.into()));
                    }
                    ["PUB", subject, reply, len] => {
                        let mut body = vec![0; len.parse::<usize>().unwrap() + 2];
                        from.read_exact(&mut body)?;
                        let asked = serde_json::from_slice(&body).unwrap();
                        let inbox = inboxes.iter().rfind(|(i, _)| reply.starts_with(i));
                        let (_, id) = inbox.unwrap();
                        for (head, body) in this.lock().answer(subject, &asked) {
                            let (h, all) = (head.len(), head.len() + body.len());
                            let how = match h {
                                0 => format!("MSG {reply} {id} {all}"),
                                _ => format!("HMSG {reply} {id} {h} {all}"),
                            };
                            to.write_all(format!("{how}\r\n{head}{body}\r\n").as_bytes())?;
                        }
                    }
                    _ => {}
                }
                line.clear();
            }
            Ok(())
        }
    }

    /// A connection to the brokers of a stream, which are yet to have something.
    async fn connected() -> (&'static Mutex<Stream>, Conn) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stream: &Mutex<Stream> = Box::leak(Box::default());
        std::thread::spawn(move || {
            let (to, _) = listener.accept().unwrap();
            let _ = Stream::serve(stream, to);
        });
        let conn = Conn {
            client: async_nats::connect(format!("nats://{addr}")).await.unwrap(),
            names: Names::new("t", "z").unwrap(),
            stamp: Stamp::new("a", "z"),
            lost: tokio::sync::watch::channel(false).1,
        };
        (stream, conn)
    }

    /// Nobody hears what is asked while a stream has no leader. To wait for an answer
    /// to that would take longer than to elect one.
    #[tokio::test]
    async fn what_nobody_heard_is_asked_again() {
        let (stream, conn) = connected().await;
        stream.lock().lost = 2;
        let start = Instant::now();
        assert!(conn.info("s").await.unwrap().is_some());
        assert!(start.elapsed() < ANSWER, "{:?}", start.elapsed());
        // It is not waited for for ever.
        stream.lock().lost = usize::MAX;
        assert!(matches!(conn.info("s").await, Err(Error::Timeout)));
    }

    /// A number that is missing in what a broker sends is one that expired, one this
    /// broker lacks, or one that somebody deleted.
    #[tokio::test]
    async fn a_missing_entry_is_looked_into() {
        let (stream, conn) = connected().await;
        let mut reader = conn.read(Of::Keys(To::General)).await.unwrap();
        let set = |any: &[u64], leader: RangeInclusive<u64>, first_seq| {
            *stream.lock() = Stream {
                any: any.to_vec(),
                leader: leader.collect(),
                first_seq,
                lost: 0,
            };
        };
        let mut mark = Mark::at(5, at(4));
        // What a read gives, and whether it asks for a check.
        macro_rules! read {
            () => {{
                let mut got = vec![];
                let until = Instant::now() + ANSWER;
                let mut sink = |time, body: &[u8]| {
                    let n = std::str::from_utf8(body).unwrap().parse().unwrap();
                    assert_eq!(time, at(n));
                    got.push(n);
                };
                let check = reader.read(&mut mark, until, &mut sink).await.unwrap();
                (got, check)
            }};
        }

        set(&[5, 6, 9, 10], 5..=10, 5);
        assert_eq!(reader.check(mark).await.unwrap(), Standing::Good(11));
        // 7 and 8 expire while the broker goes through the entries.
        set(&[5, 6, 9, 10], 9..=10, 9);
        assert_eq!(read!(), (vec![5, 6], false));
        assert_eq!(read!(), (vec![], true));
        assert_eq!(reader.check(mark).await.unwrap(), Standing::Expired);

        // Only by the clock of the broker that was asked.
        set(&[9, 10], 5..=10, 5);
        assert_eq!(read!(), (vec![7], false));
        assert_eq!(read!(), (vec![8], false));
        assert_eq!(read!(), (vec![9, 10], false));

        // 11 was deleted by hand.
        set(&[12, 13], 12..=13, 5);
        assert_eq!(reader.check(mark).await.unwrap(), Standing::Good(14));
        assert_eq!(read!(), (vec![12], false));
        assert_eq!(read!(), (vec![13], false));
        assert_eq!(mark, Mark::at(14, at(13)));
    }

    #[test]
    fn times() {
        const S: u64 = 1_000_000_000;
        assert_eq!(time("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            time("2000-02-29T12:34:56.5Z"),
            Some(951_827_696 * S + S / 2)
        );
        assert_eq!(
            time("2026-12-28T10:11:12.123456789Z"),
            Some(1_798_452_672 * S + 123_456_789)
        );
        assert_eq!(time("0001-01-01T00:00:00Z"), Some(0));
        for bad in [
            "",
            "2026-12-28",
            "2026-12-28T10:11Z",
            "2026-13-28T10:11:12Z",
            "2026-12-28T10:11:12+01:00",
        ] {
            assert_eq!(time(bad), None, "{bad:?}");
        }
        // Every few days for 400 years, and the last nanosecond of each.
        for day in (0..146_097).step_by(5) {
            for t in [day * 86_400 * S, (day + 1) * 86_400 * S - 1] {
                assert_eq!(time(&rfc3339(t)), Some(t), "{}", rfc3339(t));
            }
        }
    }
}
