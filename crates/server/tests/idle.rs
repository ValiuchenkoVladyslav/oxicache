//! What a server with nothing to do keeps. Alone in its process, as the slab is
//! the process's.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use oxicache_core::{Cache, slab_usage, spawn_crawler};
use oxicache_server::{Options, Server};
use oxicache_wire::{Op, encode_set};

const KEYS: u32 = 4000;

/// Send `op` with each of `bodies`, and read the answers, which are empty.
fn ask(c: &mut TcpStream, op: Op, bodies: impl Iterator<Item = Vec<u8>>) {
    let (mut out, mut n) = (Vec::new(), 0);
    for body in bodies {
        out.push(op as u8);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&body);
        n += 1;
    }
    c.write_all(&out).unwrap();
    let mut answers = vec![1; 5 * n];
    c.read_exact(&mut answers).unwrap();
    assert!(answers.iter().all(|&b| b == 0), "{op:?} was refused");
}

/// The entries a worker let go of last were freed with the next ones it did,
/// or never: an idle server kept them, and with each the span it was in.
#[test]
fn an_idle_server_frees_what_was_deleted_last() {
    let cache = Arc::new(Cache::new(
        NonZeroUsize::new(64 << 20).unwrap(),
        NonZeroUsize::MIN,
    ));
    spawn_crawler(&cache).unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    let server = Server::bind(addr, cache.clone(), Options::new("t"))
        .unwrap()
        .start();
    let mut conns: Vec<_> = (0..4)
        .map(|_| {
            let mut c = TcpStream::connect(server.local_addr()).unwrap();
            let token = b"\x04\x01\0\0\0t";
            c.write_all(token).unwrap();
            let mut head = [0; 5];
            c.read_exact(&mut head).unwrap();
            assert_eq!(head[0], 0);
            let len = u32::from_le_bytes(head[1..].try_into().unwrap());
            c.read_exact(&mut vec![0; len as usize]).unwrap();
            c
        })
        .collect();
    let key = |n: usize, i: u32| [&[n as u8][..], &i.to_le_bytes()].concat();
    for (n, c) in conns.iter_mut().enumerate() {
        let sets = (0..KEYS).map(|i| encode_set(&key(n, i), &[7; 300]).to_vec());
        ask(c, Op::Set, sets);
        ask(c, Op::Del, (0..KEYS).map(|i| key(n, i)));
    }
    assert_eq!(cache.len(), 0);
    let start = Instant::now();
    loop {
        let slab = slab_usage();
        let kept = slab.mapped - slab.pool - slab.free;
        if kept == 0 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "{kept} bytes kept"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(conns);
    server.shutdown();
}
