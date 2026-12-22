//! Values above a client's threshold are stored compressed, and every client
//! reads them. What is stored is looked up in the server's own cache.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use oxicache_client::{Batch, Cluster, Lease, Tcp};
use oxicache_server::{Cache, Options, Running, Server};

const MARK: u8 = 0xc1;

fn serve() -> (Running, Arc<Cache>) {
    let cache = Arc::new(Cache::new(
        NonZeroUsize::new(16 << 20).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    ));
    let opts = Options::new(b"t".to_vec());
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), cache.clone(), opts)
        .unwrap()
        .start();
    (server, cache)
}

/// A cluster of `servers` that compresses values above a threshold, if any.
async fn connect(
    servers: impl IntoIterator<Item = &(Running, Arc<Cache>)>,
    above: Option<usize>,
) -> Cluster {
    let named = |(s, _): &(Running, _)| (s.local_addr().to_string(), s.local_addr());
    let servers = servers.into_iter().map(named);
    let mut builder = Cluster::builder(servers, |_, _, _| Tcp::new("t"));
    if let Some(bytes) = above {
        builder = builder.compress_above(bytes);
    }
    builder.connect().await.unwrap()
}

/// Whether what is stored under `key` is compressed.
fn packed(cache: &Cache, key: &str) -> bool {
    cache.get(key.as_bytes()).unwrap().value()[0] == MARK
}

fn text(len: usize) -> String {
    "oxicache ".repeat(len.div_ceil(9))
}

#[tokio::test]
async fn clients_with_different_thresholds_read_each_other() {
    let server = [serve()];
    let cache = &server[0].1;
    let plain = connect(&server, None).await;
    let low = connect(&server, Some(100)).await;
    let high = connect(&server, Some(10_000)).await;
    let value = text(1000);
    for (writer, compresses) in [(&plain, false), (&low, true), (&high, false)] {
        writer.set("k", &value).await.unwrap();
        assert_eq!(packed(cache, "k"), compresses);
        for reader in [&plain, &low, &high] {
            assert_eq!(reader.get("k").await.unwrap().as_ref(), Some(&value));
        }
    }
    low.set("small", 1).await.unwrap();
    assert!(!packed(cache, "small"));
}

#[tokio::test]
async fn every_way_to_store_and_read_goes_through_it() {
    let server = [serve()];
    let cache = &server[0].1;
    let c = connect(&server, Some(100)).await;
    let (value, s) = (text(1000), Duration::from_secs(60));
    c.set("ex", &value).ex(s).await.unwrap();
    c.set("early", &value)
        .ex(s)
        .early(Duration::from_millis(1))
        .await
        .unwrap();
    assert!(c.set("add", &value).if_absent().await.unwrap());
    let Lease::Won(token) = c.get::<String>("lease").lease(s).await.unwrap() else {
        panic!("the lease of a missing key is won");
    };
    assert!(c.set("lease", &value).lease(token).await.unwrap());
    for key in ["ex", "early", "add", "lease"] {
        assert!(packed(cache, key), "{key}");
    }
    let hit = c.get::<String>("lease").lease(s).await.unwrap();
    assert_eq!(hit, Lease::Hit(value.clone()));
    assert_eq!(c.getdel("ex").await.unwrap(), Some(value));
}

/// Every kind of item that stores, long and short, around ones that do not.
fn mixed(value: &str) -> Batch {
    let s = Duration::from_secs(60);
    let mut b = Batch::new();
    b.set("b:set", value).unwrap();
    b.del("b:none");
    b.set("b:small", 1).unwrap();
    b.set_ex("b:ex", value, s).unwrap();
    b.set_ex_early("b:early", value, s, Duration::from_millis(1))
        .unwrap();
    b.add_ex("b:add", value, s).unwrap();
    b
}

const LONG: [&str; 4] = ["b:set", "b:ex", "b:early", "b:add"];

#[tokio::test]
async fn batches_are_compressed_by_the_client_that_sends_them() {
    let server = [serve()];
    let cache = &server[0].1;
    let plain = connect(&server, None).await;
    let value = text(1000);
    for (above, compresses) in [(Some(100), true), (Some(2000), false), (None, false)] {
        let c = connect(&server, above).await;
        plain.del("b:add").await.unwrap();
        c.batch(mixed(&value)).await.unwrap();
        for key in LONG {
            assert_eq!(packed(cache, key), compresses, "{key}");
        }
        assert!(!packed(cache, "b:small"));
        assert!(plain.ttl("b:ex").await.unwrap().is_some());
        let mut b = Batch::new();
        let slots = LONG.map(|k| b.get::<String>(k));
        let small = b.get::<u8>("b:small");
        let out = plain.batch(b).await.unwrap();
        for slot in slots {
            assert_eq!(out.get(slot).unwrap().as_ref(), Some(&value));
        }
        assert_eq!(out.get(small).unwrap(), Some(1));
    }
}

#[tokio::test]
async fn every_server_of_a_cluster_gets_compressed_values() {
    let servers = [serve(), serve()];
    let addrs = servers.each_ref().map(|(s, _)| s.local_addr());
    let plain = connect(&servers, None).await;
    let c = connect(&servers, Some(100)).await;
    let value = text(1000);
    let is_packed = |key: &str| {
        let owner = c.node_for(key);
        let at = addrs.iter().position(|a| a.to_string() == owner).unwrap();
        packed(&servers[at].1, key)
    };
    c.set("k", &value).await.unwrap();
    assert!(is_packed("k"));
    assert_eq!(plain.get("k").await.unwrap().as_ref(), Some(&value));
    c.batch(mixed(&value)).await.unwrap();
    for key in LONG {
        assert!(is_packed(key), "{key}");
        assert_eq!(plain.getdel(key).await.unwrap().as_ref(), Some(&value));
    }
}
