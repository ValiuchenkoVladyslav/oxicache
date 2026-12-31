//! A connection to one Kafka broker: requests, one at a time, and the login.

use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::{digest, hmac, pbkdf2, rand};
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiVersionsRequest, CreateTopicsRequest, DescribeConfigsRequest, FetchRequest,
    ListOffsetsRequest, MetadataRequest, ProduceRequest, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslHandshakeRequest,
};
use kafka_protocol::protocol::{
    Decodable, HeaderVersion, Request, StrBytes, encode_request_header_into_buffer,
};
use rustls::ClientConfig;
use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use super::super::settings::{Login, Sasl};
use super::super::{Error, Result};

const CONNECT: Duration = Duration::from_secs(3);
/// Kafka moves a leader in some 10 s, and no answer takes longer than that by
/// itself.
const ANSWER: Duration = Duration::from_secs(10);
/// No answer is larger: nothing asks for more.
const MAX_ANSWER: usize = 64 << 20;

/// The version of each request that is used. Kafka 3.0 and later have them all.
pub trait Used: Request {
    const VERSION: i16;
    const NAME: &str;
}

macro_rules! used {
    ($($request:ident: $version:literal,)*) => {
        $(impl Used for $request {
            const VERSION: i16 = $version;
            const NAME: &str = stringify!($request);
        })*
        /// Name, key and version of all of them.
        const USED: &[(&str, i16, i16)] =
            &[$((stringify!($request), $request::KEY, $request::VERSION),)*];
    };
}

used! {
    ApiVersionsRequest: 3,
    SaslHandshakeRequest: 1,
    SaslAuthenticateRequest: 2,
    MetadataRequest: 11,
    CreateTopicsRequest: 7,
    DescribeConfigsRequest: 4,
    ListOffsetsRequest: 7,
    ProduceRequest: 9,
    FetchRequest: 12,
}

trait Stream: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> Stream for T {}

pub struct Connection {
    stream: Box<dyn Stream>,
    /// Numbers requests, for an answer to be known as that of the last one. One
    /// that was given up on leaves this ahead of what comes in, and every answer
    /// after it is refused.
    asked: i32,
}

/// What is needed for every connection to a cluster.
#[derive(Clone)]
pub struct Access {
    pub tls: Option<Arc<ClientConfig>>,
    pub login: Option<Login>,
}

impl Connection {
    /// Connect to `host:port`, and log in.
    pub async fn open(at: &str, access: &Access) -> Result<Self> {
        let failed = |e: std::io::Error| Error::Broker(format!("{at}: {e}"));
        let connect = async {
            let tcp = TcpStream::connect(at).await?;
            tcp.set_nodelay(true)?;
            // One that is gone without a word: the checks of every second fail
            // long before the kernel gives up.
            Ok::<Box<dyn Stream>, std::io::Error>(match &access.tls {
                None => Box::new(tcp),
                Some(config) => {
                    let host = at.rsplit_once(':').map_or(at, |(host, _)| host);
                    let host = host.trim_start_matches('[').trim_end_matches(']');
                    let name =
                        ServerName::try_from(host.to_string()).map_err(std::io::Error::other)?;
                    let tls = TlsConnector::from(config.clone());
                    Box::new(tls.connect(name, tcp).await?)
                }
            })
        };
        let stream = timeout(CONNECT, connect).await;
        let no_answer = |_| Error::Broker(format!("{at}: no answer"));
        let stream = stream.map_err(no_answer)?;
        let mut this = Self {
            stream: stream.map_err(failed)?,
            asked: 0,
        };
        // One that hangs is connected to all the same, by its system. There may be
        // time to try another one.
        let versions = timeout(CONNECT, this.check_versions(at)).await;
        versions.map_err(no_answer)??;
        if let Some(login) = &access.login {
            this.log_in(login).await?;
        }
        Ok(this)
    }

    /// Send a request, and wait for its answer.
    pub async fn ask<R: Used>(&mut self, request: &R) -> Result<R::Response> {
        timeout(ANSWER, self.exchange(request))
            .await
            .unwrap_or(Err(Error::Timeout))
    }

    async fn exchange<R: Used>(&mut self, request: &R) -> Result<R::Response> {
        fn failed<R: Used>(e: impl std::fmt::Display) -> Error {
            Error::Broker(format!("{}: {e}", R::NAME))
        }
        self.asked = self.asked.wrapping_add(1);
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(R::VERSION)
            .with_correlation_id(self.asked)
            .with_client_id(Some(StrBytes::from("oxicache")));
        let mut b = BytesMut::new();
        b.put_i32(0);
        encode_request_header_into_buffer(&mut b, &header).map_err(failed::<R>)?;
        request.encode(&mut b, R::VERSION).map_err(failed::<R>)?;
        let len = i32::try_from(b.len() - 4).expect("requests are small");
        b[..4].copy_from_slice(&len.to_be_bytes());
        self.stream.write_all(&b).await.map_err(failed::<R>)?;
        self.stream.flush().await.map_err(failed::<R>)?;

        let len = self.stream.read_i32().await.map_err(failed::<R>)?;
        let len = usize::try_from(len).ok().filter(|l| *l <= MAX_ANSWER);
        let Some(len) = len else {
            return Err(failed::<R>("this is no Kafka"));
        };
        let mut b = BytesMut::zeroed(len);
        self.stream.read_exact(&mut b).await.map_err(failed::<R>)?;
        let mut b: Bytes = b.freeze();
        let version = R::Response::header_version(R::VERSION);
        let header = ResponseHeader::decode(&mut b, version).map_err(failed::<R>)?;
        if header.correlation_id != self.asked {
            return Err(failed::<R>("the answer to another request"));
        }
        R::Response::decode(&mut b, R::VERSION).map_err(failed::<R>)
    }

    async fn check_versions(&mut self, at: &str) -> Result<()> {
        let request = ApiVersionsRequest::default()
            .with_client_software_name("oxicache".into())
            .with_client_software_version(env!("CARGO_PKG_VERSION").into());
        let has = self.ask(&request).await?;
        for &(name, key, version) in USED {
            let known = has
                .api_keys
                .iter()
                .any(|k| k.api_key == key && (k.min_version..=k.max_version).contains(&version));
            // Listed only where they are of use.
            if !known && !name.starts_with("Sasl") {
                return Err(Error::Setup(format!(
                    "{at} does not take version {version} of {name}: Kafka 3.0 or later is needed"
                )));
            }
        }
        Ok(())
    }

    async fn log_in(&mut self, login: &Login) -> Result<()> {
        let Login::Password {
            user,
            password,
            sasl,
        } = login
        else {
            return Err(Error::Setup(
                "--log-credentials are for NATS, give a --log-user and a --log-password".into(),
            ));
        };
        let (mechanism, scram) = match sasl {
            Sasl::Plain => ("PLAIN", None),
            Sasl::ScramSha256 => ("SCRAM-SHA-256", Some(&SHA256)),
            Sasl::ScramSha512 => ("SCRAM-SHA-512", Some(&SHA512)),
        };
        let request = SaslHandshakeRequest::default().with_mechanism(mechanism.into());
        let answer = self.ask(&request).await?;
        if answer.error_code != 0 {
            let has: Vec<&str> = answer.mechanisms.iter().map(|m| m.as_str()).collect();
            return Err(Error::Setup(format!(
                "the broker does not take {mechanism}, but {}: see --log-sasl",
                has.join(", ")
            )));
        }
        let Some(scram) = scram else {
            let plain = format!("\0{user}\0{password}");
            return self.show(plain.into()).await.map(|_| ());
        };
        let mut nonce = [0; 24];
        rand::fill(&mut nonce).map_err(|_| Error::Setup("no random numbers".into()))?;
        let nonce = BASE64_STANDARD.encode(nonce);
        let mut client = Scram::new(scram, user, password, &nonce);
        let first = self.show(client.first().into()).await?;
        let last = client.last(&first)?;
        let proof = self.show(last.into()).await?;
        client.check(&proof)
    }

    /// Show the broker a part of the login, for its answer to that.
    async fn show(&mut self, part: Bytes) -> Result<Bytes> {
        let request = SaslAuthenticateRequest::default().with_auth_bytes(part);
        let answer = self.ask(&request).await?;
        if answer.error_code != 0 {
            let why = answer.error_message.as_deref().unwrap_or("no reason given");
            return Err(Error::Setup(format!("the broker refuses the login: {why}")));
        }
        Ok(answer.auth_bytes)
    }
}

/// What the two kinds of SCRAM hash with.
struct Hash {
    digest: &'static digest::Algorithm,
    hmac: hmac::Algorithm,
    pbkdf2: pbkdf2::Algorithm,
}

static SHA256: Hash = Hash {
    digest: &digest::SHA256,
    hmac: hmac::HMAC_SHA256,
    pbkdf2: pbkdf2::PBKDF2_HMAC_SHA256,
};
static SHA512: Hash = Hash {
    digest: &digest::SHA512,
    hmac: hmac::HMAC_SHA512,
    pbkdf2: pbkdf2::PBKDF2_HMAC_SHA512,
};

/// The client's side of SCRAM (RFC 5802): it shows that it knows the password
/// without giving it away, and that the broker does too.
struct Scram<'a> {
    hash: &'static Hash,
    password: &'a str,
    /// The first message without its start, `n,,`.
    first: String,
    nonce: &'a str,
    /// What the broker is to answer in the end.
    expected: Vec<u8>,
}

impl<'a> Scram<'a> {
    fn new(hash: &'static Hash, user: &str, password: &'a str, nonce: &'a str) -> Self {
        let user = user.replace('=', "=3D").replace(',', "=2C");
        Self {
            hash,
            password,
            first: format!("n={user},r={nonce}"),
            nonce,
            expected: Vec::new(),
        }
    }

    fn first(&self) -> String {
        format!("n,,{}", self.first)
    }

    fn last(&mut self, theirs: &[u8]) -> Result<String> {
        let wrong = || Error::Broker("the broker's part of the login cannot be read".into());
        let theirs = std::str::from_utf8(theirs).map_err(|_| wrong())?;
        let field = |name: &str| theirs.split(',').find_map(|f| f.strip_prefix(name));
        let nonce = field("r=").filter(|n| n.starts_with(self.nonce) && *n != self.nonce);
        let salt = field("s=").and_then(|s| BASE64_STANDARD.decode(s).ok());
        let rounds = field("i=").and_then(|i| i.parse::<u32>().ok());
        let (Some(nonce), Some(salt), Some(rounds)) = (nonce, salt, rounds) else {
            return Err(wrong());
        };
        let rounds = rounds.try_into().map_err(|_| wrong())?;

        let mut salted = vec![0; self.hash.digest.output_len()];
        pbkdf2::derive(
            self.hash.pbkdf2,
            rounds,
            &salt,
            self.password.as_bytes(),
            &mut salted,
        );
        let sign = |key: &[u8], what: &[u8]| {
            let key = hmac::Key::new(self.hash.hmac, key);
            hmac::sign(&key, what).as_ref().to_vec()
        };
        // `biws` is `n,,`: no binding to the TLS channel.
        let last = format!("c=biws,r={nonce}");
        let all = format!("{},{theirs},{last}", self.first);
        let client_key = sign(&salted, b"Client Key");
        let stored = digest::digest(self.hash.digest, &client_key);
        let signature = sign(stored.as_ref(), all.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&signature)
            .map(|(a, b)| a ^ b)
            .collect();
        self.expected = sign(&sign(&salted, b"Server Key"), all.as_bytes());
        Ok(format!("{last},p={}", BASE64_STANDARD.encode(proof)))
    }

    fn check(&self, theirs: &[u8]) -> Result<()> {
        let expected = format!("v={}", BASE64_STANDARD.encode(&self.expected));
        if theirs.split(|b| *b == b',').next() == Some(expected.as_bytes()) {
            Ok(())
        } else {
            Err(Error::Setup(
                "the broker does not know this server's password: it is somebody else".into(),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// It has its share of the 10 s in which a server that starts tries them all.
    #[test]
    fn a_broker_that_hangs_is_given_up() {
        let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = hangs.local_addr().unwrap().to_string();
        let access = Access {
            tls: None,
            login: None,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let start = std::time::Instant::now();
        let opened = rt.block_on(Connection::open(&at, &access));
        assert!(matches!(opened, Err(Error::Broker(_))));
        assert!(start.elapsed() < ANSWER * 2 / 3, "{:?}", start.elapsed());
    }

    /// The example of RFC 7677.
    #[test]
    fn scram() {
        let mut c = Scram::new(&SHA256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(c.first(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let last = c.last(
            b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
        );
        assert_eq!(
            last.unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        c.check(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(c.check(b"v=AAAA").is_err());
        assert!(c.check(b"e=other-error").is_err());
        for bad in [
            &b"r=other,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"[..],
            b"r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            b"r=rOprNGfwEbeRWgbNEkqOx,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=0",
            b"r=rOprNGfwEbeRWgbNEkqOx,i=4096",
            b"\xff",
        ] {
            assert!(c.last(bad).is_err());
        }
        let c = Scram::new(&SHA512, "a=b,c", "", "x");
        assert_eq!(c.first(), "n,,n=a=3Db=2Cc,r=x");
    }
}
