//! The logs in Kafka, 3.0 or later: a topic each, with one partition.
//!
//! An entry is a record whose key says who wrote it and of which key, so that
//! compaction leaves the newest of each; in the state log it only says who.
//! A key and its value together are the entry's body.
//!
//! Kafka tells nobody when an unclean start or a restored disk took a topic back
//! to older data: where a server reads on may then hold other entries than those it
//! read. The broker's times give that away: whatever was read was written up to
//! [`Mark::time`], so the first entry after that time has to be one that was not
//! read yet.

mod conn;
mod records;

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::metadata_response::{MetadataResponse, MetadataResponseTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    BrokerId, CreateTopicsRequest, DescribeConfigsRequest, FetchRequest, ListOffsetsRequest,
    MetadataRequest, ProduceRequest, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep};
use tracing::info;

use super::entry::{self, Mark, Stamp, State, now};
use super::outbox::{MOST_BYTES, MOST_KEYS, To};
use super::settings::{Cluster, Names, Settings};
use super::{Error, Of, Provider, Reading, Result, Session, Standing};
use conn::{Access, Connection};

/// How long the broker gathers entries before it answers a read.
const GATHER_MS: i32 = 50;
/// It answers at once when it has this much.
const ENOUGH: i32 = 256 << 10;
/// The most it answers with.
const MOST: i32 = 8 << 20;
/// How long it tries to have entries written by most of the brokers.
const WRITE_MS: i32 = 8_000;
/// How long a broker of this zone is read from before the leader is asked again
/// which one that is, and how often who leads is looked up.
const LOOK_AROUND: Duration = Duration::from_secs(10);
/// A connection that was not written to for this long is not used again. Brokers
/// close it after ten minutes, and what is between here and there may do so earlier
/// without a word.
const IDLE: Duration = Duration::from_secs(60);
/// The most bytes of a batch: the keys sent at once, and what each has around it.
const BATCH: usize = 512 << 10;
const _: () = assert!(MOST_BYTES + MOST_KEYS * (Stamp::LEN + 16) < BATCH);
/// A segment is not compacted, nor deleted, while it is written to.
const SEGMENTS: u32 = 6;
/// Times are in nanoseconds here, and in milliseconds there.
const MS: u64 = 1_000_000;

/// Instead of a time in a ListOffsets: the end, the start, and the latest time.
const LATEST: i64 = -1;
const EARLIEST: i64 = -2;
const MAX_TIME: i64 = -3;

/// Error codes that are not the end of a session.
const OFFSET_OUT_OF_RANGE: i16 = 1;
const UNKNOWN_TOPIC: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const TOPIC_EXISTS: i16 = 36;
const OFFSET_NOT_AVAILABLE: i16 = 78;
/// That are about how this server or the cluster is set up.
const INVALID_REPLICATION_FACTOR: i16 = 38;
const TOPIC_AUTHORIZATION: i16 = 29;
const CLUSTER_AUTHORIZATION: i16 = 31;

/// The error a code stands for.
fn failed(what: &str, code: i16) -> Error {
    match code {
        INVALID_REPLICATION_FACTOR => Error::Setup(format!(
            "{what}: there are fewer brokers than --log-replicas"
        )),
        TOPIC_AUTHORIZATION | CLUSTER_AUTHORIZATION => {
            Error::Setup(format!("{what}: the broker does not allow it"))
        }
        code => {
            let error = kafka_protocol::ResponseError::try_from_code(code);
            let name = error.map_or_else(|| format!("error {code}"), |e| format!("{e:?}"));
            Error::Broker(format!("{what}: {name}"))
        }
    }
}

fn missing(what: &str) -> Error {
    Error::Broker(format!("an answer without the {what} that was asked for"))
}

fn topic(name: &str) -> TopicName {
    TopicName(StrBytes::from(name.to_string()))
}

/// The logs of one server's zone in Kafka.
pub struct Kafka<'a> {
    at: &'a Cluster,
    names: &'a Names,
    settings: &'a Settings,
    stamp: Stamp,
}

impl<'a> Kafka<'a> {
    pub fn new(at: &'a Cluster, names: &'a Names, settings: &'a Settings, stamp: Stamp) -> Self {
        Self {
            at,
            names,
            settings,
            stamp,
        }
    }

    /// A connection to any broker.
    async fn enter(&self, access: &Access) -> Result<Connection> {
        let mut last = Error::Setup("--log names no broker".into());
        // Another one first each time: the last may be cut off from the others.
        let start = now() as usize / 1_000 % self.at.servers.len().max(1);
        let servers = self.at.servers.iter();
        for at in servers.cycle().skip(start).take(self.at.servers.len()) {
            match Connection::open(at, access).await {
                Ok(c) => return Ok(c),
                Err(e @ Error::Setup(_)) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// How the topics are to be set up.
    fn config(&self) -> [(&'static str, String); 8] {
        let kept = self.settings.retention;
        [
            // By age, and by nothing else.
            ("cleanup.policy", "compact,delete".into()),
            ("retention.ms", kept.as_millis().to_string()),
            ("retention.bytes", "-1".into()),
            // The broker's clock, not that of whoever writes.
            ("message.timestamp.type", "LogAppendTime".into()),
            ("compression.type", "producer".into()),
            // At the least.
            ("max.message.bytes", BATCH.to_string()),
            // An entry is written once most of the replicas have it, and none that
            // lacks some can lead.
            ("min.insync.replicas", self.majority().to_string()),
            ("unclean.leader.election.enable", "false".into()),
        ]
    }

    fn majority(&self) -> usize {
        self.settings.replicas / 2 + 1
    }

    /// Create the topics of `missing`.
    async fn create(&self, conn: &mut Connection, missing: &[String]) -> Result<()> {
        let segment = (self.settings.retention / SEGMENTS).as_millis();
        let extra = [("segment.ms", segment.to_string())];
        let configs = self.config().into_iter().chain(extra);
        let configs: Vec<_> = configs
            .map(|(name, value)| {
                CreatableTopicConfig::default()
                    .with_name(name.into())
                    .with_value(Some(value.into()))
            })
            .collect();
        let replicas = i16::try_from(self.settings.replicas).unwrap_or(i16::MAX);
        let topics = missing.iter().map(|name| {
            info!(log = name, "creating a log");
            CreatableTopic::default()
                .with_name(topic(name))
                .with_num_partitions(1)
                .with_replication_factor(replicas)
                .with_configs(configs.clone())
        });
        let request = CreateTopicsRequest::default()
            .with_topics(topics.collect())
            .with_timeout_ms(WRITE_MS);
        for t in conn.ask(&request).await?.topics {
            if t.error_code != 0 && t.error_code != TOPIC_EXISTS {
                return Err(failed(&format!("creating {}", *t.name), t.error_code));
            }
        }
        Ok(())
    }

    /// See that the topics are as they have to be.
    async fn check(&self, conn: &mut Connection, topics: &HashMap<String, Place>) -> Result<()> {
        let resources = topics.keys().map(|name| {
            DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(name.clone().into())
                .with_configuration_keys(None)
        });
        let request = DescribeConfigsRequest::default().with_resources(resources.collect());
        for t in conn.ask(&request).await?.results {
            let name = t.resource_name.as_str();
            if t.error_code != 0 {
                return Err(failed(&format!("the settings of {name}"), t.error_code));
            }
            let place = topics.get(name).ok_or_else(|| missing("topic"))?;
            let mut wrong = Vec::new();
            if place.partitions != 1 {
                wrong.push(format!("it has {} partitions, not 1", place.partitions));
            }
            for (key, want) in self.config() {
                let is = t.configs.iter().find(|c| &*c.name == key);
                let is = is.and_then(|c| c.value.as_deref()).unwrap_or("not set");
                let same = match key {
                    "cleanup.policy" => {
                        let set = |s: &str| -> BTreeSet<String> {
                            s.split(',').map(|p| p.trim().to_string()).collect()
                        };
                        set(is) == set(&want)
                    }
                    "compression.type" => matches!(is, "producer" | "uncompressed"),
                    "max.message.bytes" => is.parse().is_ok_and(|n: usize| n >= BATCH),
                    // Of the replicas it has, whoever created it.
                    "min.insync.replicas" => {
                        is.parse().is_ok_and(|n: usize| n > place.replicas / 2)
                    }
                    _ => is == want,
                };
                if !same {
                    wrong.push(format!("{key} is {is} and has to be {want}"));
                }
            }
            if !wrong.is_empty() {
                return Err(Error::Setup(format!(
                    "the topic {name} cannot be a log: {}. Delete it for a server to create it, \
                     or choose another --log-prefix",
                    wrong.join("; ")
                )));
            }
        }
        Ok(())
    }
}

/// Where a topic is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Place {
    leader: BrokerId,
    epoch: i32,
    partitions: usize,
    replicas: usize,
}

/// Who is who in the cluster, as one of its brokers says.
async fn metadata(conn: &mut Connection, names: &[String]) -> Result<MetadataResponse> {
    let topics = names
        .iter()
        .map(|n| MetadataRequestTopic::default().with_name(Some(topic(n))));
    let request = MetadataRequest::default()
        .with_topics(Some(topics.collect()))
        .with_allow_auto_topic_creation(false);
    conn.ask(&request).await
}

/// Where the brokers are.
fn addresses(known: &MetadataResponse) -> HashMap<BrokerId, String> {
    let brokers = known.brokers.iter().map(|b| {
        let host = match b.host.contains(':') {
            true => format!("[{}]", b.host),
            false => b.host.to_string(),
        };
        (b.node_id, format!("{host}:{}", b.port))
    });
    brokers.collect()
}

fn place(t: &MetadataResponseTopic) -> Result<Place> {
    let name = t.name.as_ref().map_or("a topic", |n| n.as_str());
    if t.error_code != 0 {
        return Err(failed(name, t.error_code));
    }
    let first = t.partitions.first().ok_or_else(|| missing("partition"))?;
    if first.leader_id.0 < 0 {
        return Err(failed(name, LEADER_NOT_AVAILABLE));
    }
    Ok(Place {
        leader: first.leader_id,
        epoch: first.leader_epoch,
        partitions: t.partitions.len(),
        replicas: first.replica_nodes.len(),
    })
}

impl Provider for Kafka<'_> {
    type Session = Conn;
    const EXPIRES: bool = false;

    async fn connect(&self) -> Result<Conn> {
        let access = Access {
            tls: self.at.tls.clone(),
            login: self.at.login.clone(),
        };
        let mut conn = self.enter(&access).await?;
        let names = Of::ALL.map(|of| self.names.of(of));
        let (known, brokers) = loop {
            let known = metadata(&mut conn, &names).await?;
            let brokers = addresses(&known);
            let absent = known
                .topics
                .iter()
                .filter(|t| t.error_code == UNKNOWN_TOPIC);
            let absent: Vec<String> = absent
                .filter_map(|t| t.name.as_ref().map(|n| n.as_str().to_string()))
                .collect();
            if absent.is_empty() {
                break (known, brokers);
            }
            // With ZooKeeper, as before Kafka 4, no other broker takes this.
            let controller = brokers.get(&known.controller_id);
            let controller = controller.ok_or_else(|| missing("controller"))?;
            let mut controller = Connection::open(controller, &access).await?;
            self.create(&mut controller, &absent).await?;
            // Not every broker knows at once.
            sleep(Duration::from_millis(100)).await;
        };
        let mut places = HashMap::new();
        for t in &known.topics {
            let name = t.name.as_ref().ok_or_else(|| missing("topic"))?;
            places.insert(name.as_str().to_string(), place(t)?);
        }
        self.check(&mut conn, &places).await?;
        Ok(Conn {
            brokers,
            places,
            access,
            names: self.names.clone(),
            stamp: self.stamp,
            guide: Mutex::new(conn),
            writers: Default::default(),
        })
    }
}

/// Connections to the brokers a server deals with.
pub struct Conn {
    brokers: HashMap<BrokerId, String>,
    places: HashMap<String, Place>,
    access: Access,
    names: Names,
    stamp: Stamp,
    /// To the broker that told who leads.
    guide: Mutex<Connection>,
    /// To those that take entries, by log, and since when they are idle: made when
    /// needed.
    writers: [Mutex<Option<(Connection, Instant)>>; 3],
}

impl Conn {
    async fn open(&self, broker: BrokerId) -> Result<Connection> {
        let at = self.brokers.get(&broker);
        let at = at.ok_or_else(|| Error::Broker(format!("no address of broker {}", broker.0)))?;
        Connection::open(at, &self.access).await
    }

    fn place(&self, name: &str) -> Result<Place> {
        self.places
            .get(name)
            .copied()
            .ok_or_else(|| missing("topic"))
    }

    /// Write these records, and return once most of the brokers have them.
    async fn write(&self, of: Of, records: impl Iterator<Item = (Vec<u8>, Vec<u8>)>) -> Result<()> {
        let name = self.names.of(of);
        let writer = match of {
            Of::Keys(to) => &self.writers[to as usize],
            Of::State => &self.writers[2],
        };
        let mut writer = writer.lock().await;
        writer.take_if(|(_, idle)| idle.elapsed() > IDLE);
        let (conn, idle) = match &mut *writer {
            Some(c) => c,
            none => {
                let conn = self.open(self.place(&name)?.leader).await?;
                none.insert((conn, Instant::now()))
            }
        };
        let records = records::encode(records, (now() / MS) as i64);
        let partition = PartitionProduceData::default().with_records(Some(records));
        let data = TopicProduceData::default()
            .with_name(topic(&name))
            .with_partition_data(vec![partition]);
        let request = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(WRITE_MS)
            .with_topic_data(vec![data]);
        let answer = conn.ask(&request).await?;
        *idle = Instant::now();
        let partition = answer.responses.first();
        let partition = partition.and_then(|t| t.partition_responses.first());
        match partition.ok_or_else(|| missing("partition"))?.error_code {
            0 => Ok(()),
            code => Err(failed(&format!("writing to {name}"), code)),
        }
    }

    async fn reader(&self, of: Of) -> Result<Reader> {
        let name = self.names.of(of);
        let place = self.place(&name)?;
        Ok(Reader {
            leader: self.open(place.leader).await?,
            source: None,
            brokers: self.brokers.clone(),
            access: self.access.clone(),
            zone: StrBytes::from(self.names.zone.clone()),
            topic: topic(&name),
            place,
            checked: None,
        })
    }
}

impl Session for Conn {
    type Reading = Reader;

    async fn read(&self, of: Of) -> Result<Reader> {
        self.reader(of).await
    }

    async fn send(&self, to: To, keys: &[u8]) -> Result<()> {
        let stamp = self.stamp.encode();
        let records = entry::keys(keys).map(|of| {
            let mut key = Vec::with_capacity(Stamp::LEN + entry::len_of(of));
            key.extend_from_slice(&stamp);
            entry::push(&mut key, of);
            // Empty, and not absent: that would stand for a deletion, which
            // compaction forgets.
            (key, Vec::new())
        });
        self.write(Of::Keys(to), records).await
    }

    async fn announce(&self, state: State) -> Result<()> {
        let record = (self.stamp.encode().to_vec(), vec![state.encode()]);
        self.write(Of::State, [record].into_iter()).await
    }

    async fn last(&self, of: Of) -> Result<Option<Vec<u8>>> {
        let mut reader = self.reader(of).await?;
        let (end, _) = reader.offset(LATEST).await?;
        let (start, _) = reader.offset(EARLIEST).await?;
        // The newest batch is never compacted away, but may hold no more than one
        // that ends here.
        let mut mark = Mark::at(end.saturating_sub(1).max(start), 0);
        let mut last = None;
        let give_up = Instant::now() + Duration::from_secs(5);
        while mark.next.is_some_and(|n| n < end) && Instant::now() < give_up {
            let sink = &mut |_, body: &[u8]| last = Some(body.to_vec());
            if reader.fetch(&mut mark, sink).await? {
                break;
            }
        }
        Ok(last)
    }

    async fn lost(&self) -> Error {
        // Who leads may change without the old leader knowing: cut off, it answers
        // as before.
        loop {
            sleep(LOOK_AROUND).await;
            let names: Vec<String> = self.places.keys().cloned().collect();
            let known = match metadata(&mut *self.guide.lock().await, &names).await {
                Ok(known) => known,
                Err(e) => return e,
            };
            for t in &known.topics {
                let name = t.name.as_ref().map_or("", |n| n.as_str());
                match place(t) {
                    Ok(now) if self.places.get(name) == Some(&now) => {}
                    Ok(_) => return Error::Broker(format!("{name} has another leader")),
                    Err(e) => return e,
                }
            }
        }
    }
}

/// Reads one topic.
pub struct Reader {
    leader: Connection,
    /// Where entries are read, if not from the leader: a broker of this zone, and
    /// since when.
    source: Option<(Connection, Instant)>,
    brokers: HashMap<BrokerId, String>,
    access: Access,
    zone: StrBytes,
    topic: TopicName,
    place: Place,
    /// Where the log ended once its settings were seen to be right.
    checked: Option<u64>,
}

impl Reader {
    /// The number of the first entry written at `time`, in milliseconds, or later,
    /// and its time. For [`LATEST`] and [`EARLIEST`] where the log ends or starts.
    /// `u64::MAX` if there is none.
    async fn offset(&mut self, time: i64) -> Result<(u64, i64)> {
        let partition = ListOffsetsPartition::default()
            .with_current_leader_epoch(self.place.epoch)
            .with_timestamp(time);
        let request = ListOffsetsRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(self.topic.clone())
                    .with_partitions(vec![partition]),
            ]);
        let answer = self.leader.ask(&request).await?;
        let partition = answer.topics.first().and_then(|t| t.partitions.first());
        let found = partition.ok_or_else(|| missing("partition"))?;
        if found.error_code != 0 {
            return Err(failed(&self.topic, found.error_code));
        }
        let offset = u64::try_from(found.offset).unwrap_or(u64::MAX);
        Ok((offset, found.timestamp))
    }

    /// Entries from `mark` on; none if none comes in a moment. `true` if there is
    /// no such place in the log.
    async fn fetch(&mut self, mark: &mut Mark, sink: &mut impl FnMut(u64, &[u8])) -> Result<bool> {
        let next = mark.next.unwrap_or(0) as i64;
        let partition = FetchPartition::default()
            .with_current_leader_epoch(self.place.epoch)
            .with_fetch_offset(next)
            .with_partition_max_bytes(MOST);
        let request = FetchRequest::default()
            .with_max_wait_ms(GATHER_MS)
            .with_min_bytes(ENOUGH)
            .with_max_bytes(MOST)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(self.topic.clone())
                    .with_partitions(vec![partition]),
            ])
            .with_rack_id(self.zone.clone());
        self.source
            .take_if(|(_, since)| since.elapsed() > LOOK_AROUND);
        let near = self.source.is_some();
        let conn = match &mut self.source {
            Some((conn, _)) => conn,
            None => &mut self.leader,
        };
        let answer = conn.ask(&request).await?;
        if answer.error_code != 0 {
            return Err(failed(&self.topic, answer.error_code));
        }
        let partition = answer.responses.into_iter().next();
        let partition = partition.and_then(|t| t.partitions.into_iter().next());
        let got = partition.ok_or_else(|| missing("partition"))?;
        match got.error_code {
            0 => {}
            // A broker that is behind the leader: later.
            OFFSET_NOT_AVAILABLE => {
                sleep(Duration::from_millis(GATHER_MS as u64)).await;
                return Ok(false);
            }
            OFFSET_OUT_OF_RANGE if near => {
                self.source = None;
                return Ok(false);
            }
            OFFSET_OUT_OF_RANGE => return Ok(true),
            code => return Err(failed(&self.topic, code)),
        }
        let preferred = got.preferred_read_replica;
        if !near && preferred.0 >= 0 && preferred != self.place.leader {
            let at = self.brokers.get(&preferred);
            let at = at.ok_or_else(|| missing("broker"))?;
            let conn = Connection::open(at, &self.access).await?;
            self.source = Some((conn, Instant::now()));
        }
        let records: Bytes = got.records.unwrap_or_default();
        let mut records = &records[..];
        let mut body = Vec::new();
        let mut give = |time: i64, key: &[u8], value: &[u8]| {
            let time = time as u64 * MS;
            if value.is_empty() {
                sink(time, key);
            } else {
                body.clear();
                body.extend_from_slice(key);
                body.extend_from_slice(value);
                sink(time, &body);
            }
        };
        loop {
            let batch = records::decode(&mut records, next, &mut give);
            let batch = batch
                .map_err(|_| Error::Broker(format!("a batch of {} cannot be read", *self.topic)))?;
            let Some(batch) = batch else {
                return Ok(false);
            };
            let next = u64::try_from(batch.next).unwrap_or(0);
            if batch.compressed {
                // No server compresses. A broker does if the topic was set to it since:
                // connecting again tells.
                if self.checked.is_some_and(|end| next > end) {
                    let why = format!("a batch of {} is compressed", *self.topic);
                    return Err(Error::Broker(why));
                }
                give(batch.time, &[], &[]);
            }
            // Leaders take turns, and their clocks need not agree.
            let time = u64::try_from(batch.time).unwrap_or(0) * MS;
            *mark = Mark::at(mark.next.unwrap_or(0).max(next), mark.time.max(time));
        }
    }
}

impl Reading for Reader {
    async fn check(&mut self, mark: Mark) -> Result<Standing> {
        let next = mark.next.unwrap_or(0);
        let (end, _) = self.offset(LATEST).await?;
        self.checked.get_or_insert(end);
        if end < next {
            return Ok(Standing::Older);
        }
        let (start, _) = self.offset(EARLIEST).await?;
        if start > next {
            return Ok(Standing::Expired);
        }
        let after = i64::try_from(mark.time / MS).unwrap_or(i64::MAX - 1) + 1;
        let (later, _) = self.offset(after).await?;
        Ok(if later < next {
            Standing::Older
        } else {
            Standing::Good(end)
        })
    }

    async fn find(&mut self, time: u64) -> Result<Mark> {
        let from = i64::try_from(time / MS).unwrap_or(i64::MAX);
        // The end first: what is written in between is read once more.
        let (end, _) = self.offset(LATEST).await?;
        let (next, _) = self.offset(from).await?;
        if next < end {
            return Ok(Mark::at(next, time.saturating_sub(MS)));
        }
        let (_, latest) = self.offset(MAX_TIME).await?;
        Ok(Mark::at(end, u64::try_from(latest).unwrap_or(0) * MS))
    }

    async fn read(
        &mut self,
        mark: &mut Mark,
        _until: Instant,
        sink: &mut impl FnMut(u64, &[u8]),
    ) -> Result<bool> {
        self.fetch(mark, sink).await
    }
}

#[cfg(test)]
mod tests {
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::metadata_response::MetadataResponseBroker;
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, TopicProduceResponse,
    };
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsResponse, ProduceResponse, RequestHeader, ResponseHeader,
    };
    use kafka_protocol::protocol::{Encodable, HeaderVersion, decode_request_header_from_buffer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    use super::*;

    /// Two brokers without topics, of which the second is the controller.
    struct Brokers {
        ports: [u16; 2],
        /// By number, who was asked to create topics.
        creates: mpsc::UnboundedReceiver<usize>,
    }

    impl Brokers {
        async fn start() -> Self {
            let listeners = [
                TcpListener::bind("127.0.0.1:0").await.unwrap(),
                TcpListener::bind("127.0.0.1:0").await.unwrap(),
            ];
            let ports = [0, 1].map(|i: usize| listeners[i].local_addr().unwrap().port());
            let (asked, creates) = mpsc::unbounded_channel();
            for (i, l) in listeners.into_iter().enumerate() {
                let asked = asked.clone();
                tokio::spawn(async move {
                    while let Ok((to, _)) = l.accept().await {
                        tokio::spawn(serve(to, i, ports, asked.clone()));
                    }
                });
            }
            Self { ports, creates }
        }
    }

    /// Answer as a broker does. It hangs up once something was written.
    async fn serve(
        mut to: TcpStream,
        i: usize,
        ports: [u16; 2],
        asked: mpsc::UnboundedSender<usize>,
    ) -> std::io::Result<()> {
        fn encode<T: Encodable + HeaderVersion>(to: &RequestHeader, body: &T) -> BytesMut {
            let version = to.request_api_version;
            let head = ResponseHeader::default().with_correlation_id(to.correlation_id);
            let mut b = BytesMut::new();
            head.encode(&mut b, T::header_version(version)).unwrap();
            body.encode(&mut b, version).unwrap();
            b
        }
        loop {
            let mut b = BytesMut::zeroed(to.read_i32().await? as usize);
            to.read_exact(&mut b).await?;
            let head = decode_request_header_from_buffer(&mut b.freeze()).unwrap();
            let api = ApiKey::try_from(head.request_api_key).unwrap();
            let answer = match api {
                ApiKey::ApiVersions => {
                    let all = (0..100).map(|key| {
                        let api = ApiVersion::default().with_api_key(key);
                        api.with_max_version(99)
                    });
                    encode(
                        &head,
                        &ApiVersionsResponse::default().with_api_keys(all.collect()),
                    )
                }
                ApiKey::Metadata => {
                    let brokers = [0, 1].map(|i: usize| {
                        MetadataResponseBroker::default()
                            .with_node_id(BrokerId(i as i32))
                            .with_host("127.0.0.1".into())
                            .with_port(ports[i].into())
                    });
                    let absent = MetadataResponseTopic::default()
                        .with_name(Some(topic("t-general")))
                        .with_error_code(UNKNOWN_TOPIC);
                    let known = MetadataResponse::default()
                        .with_brokers(brokers.into())
                        .with_controller_id(BrokerId(1))
                        .with_topics(vec![absent]);
                    encode(&head, &known)
                }
                ApiKey::Produce => {
                    let partition = PartitionProduceResponse::default();
                    let topic = TopicProduceResponse::default();
                    let topic = topic.with_partition_responses(vec![partition]);
                    encode(
                        &head,
                        &ProduceResponse::default().with_responses(vec![topic]),
                    )
                }
                ApiKey::CreateTopics => {
                    let _ = asked.send(i);
                    return Ok(());
                }
                other => panic!("{other:?}"),
            };
            let mut b = BytesMut::new();
            b.put_i32(answer.len() as i32);
            b.extend_from_slice(&answer);
            to.write_all(&b).await?;
            if api == ApiKey::Produce {
                return Ok(());
            }
        }
    }

    /// A broker ends a connection that nothing was written to for ten minutes. That
    /// is no failure.
    #[tokio::test]
    async fn an_idle_connection_is_not_written_to() {
        let at = format!("127.0.0.1:{}", Brokers::start().await.ports[0]);
        let access = Access {
            tls: None,
            login: None,
        };
        let names = Names::new("t", "z").unwrap();
        let place = Place {
            leader: BrokerId(0),
            epoch: 0,
            partitions: 1,
            replicas: 1,
        };
        let conn = Conn {
            brokers: [(BrokerId(0), at.clone())].into(),
            places: Of::ALL.map(|of| (names.of(of), place)).into(),
            guide: Mutex::new(Connection::open(&at, &access).await.unwrap()),
            access,
            names,
            stamp: Stamp::new("a", "z"),
            writers: Default::default(),
        };
        for of in Of::ALL {
            let write = || conn.write(of, [(vec![1], vec![])].into_iter());
            write().await.unwrap();
            for writer in &conn.writers {
                if let Some((_, idle)) = &mut *writer.lock().await {
                    *idle = Instant::now().checked_sub(2 * IDLE).unwrap();
                }
            }
            write().await.unwrap();
        }
    }

    #[tokio::test]
    async fn the_controller_creates_topics() {
        let mut brokers = Brokers::start().await;
        let names = Names::new("t", "z").unwrap();
        let at = Cluster {
            servers: vec![format!("127.0.0.1:{}", brokers.ports[0])],
            tls: None,
            login: None,
        };
        let settings = Settings {
            broker: super::super::Broker::Kafka(at.clone()),
            prefix: "t".into(),
            replicas: 2,
            queue: 1,
            retention: super::super::RETENTION,
        };
        let kafka = Kafka::new(&at, &names, &settings, Stamp::new("a", "z"));
        assert!(kafka.connect().await.is_err(), "it hangs up");
        assert_eq!(brokers.creates.recv().await, Some(1));
    }
}
