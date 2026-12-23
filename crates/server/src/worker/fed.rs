//! A worker's loop without its ring, for `bench/frames`: input goes in and
//! answers come out by function call, through the same [`Io`] and
//! [`Session`](super::Session) as from a socket. callgrind cannot run
//! io_uring, and a benchmark over sockets is mostly the kernel.

use std::sync::Arc;

use bytes::BytesMut;
use oxicache_core::{Cache, epoch};

use super::session::Io;
use super::{Session, Warm};

/// Connections served by one thread, as a worker serves them.
pub struct Fed {
    conns: Vec<Io>,
    /// As a worker's `out_pool`.
    pool: Vec<BytesMut>,
}

impl Fed {
    /// `conns` connections to `cache` with the token `token`, over HTTP or
    /// the framed protocol. They are fed nothing yet: not even an AUTH.
    pub fn new(cache: Arc<Cache>, token: &[u8], conns: usize, http: bool) -> Self {
        let sessions: Vec<Box<dyn Session>> = crate::tcp::sessions(cache, token, conns, http);
        Self {
            conns: sessions.into_iter().map(Io::new).collect(),
            pool: Vec::new(),
        }
    }

    /// One batch of completions: a receive of `inputs[i]` on connection
    /// `i`, for as many as there are. `sent` is given each connection's
    /// answers, slice by slice, as a send would take them.
    pub fn turn(&mut self, inputs: &[&[u8]], sent: &mut dyn FnMut(usize, &[u8])) {
        let guard = epoch::pin();
        if inputs.len() > 1 {
            let mut warm = Warm::new(&guard);
            for (io, data) in self.conns.iter().zip(inputs) {
                if io.serves_in_place() {
                    io.session.warm(data, &mut warm);
                }
            }
            warm.flush();
        }
        for (io, data) in self.conns.iter_mut().zip(inputs) {
            if io.out.wants_chunk()
                && let Some(b) = self.pool.pop()
            {
                io.out.adopt(b);
            }
            io.feed(data, &guard);
        }
        for (i, io) in self.conns.iter_mut().enumerate().take(inputs.len()) {
            loop {
                for s in io.out.slices() {
                    sent(i, s);
                }
                io.out.advance(io.out.len());
                if !std::mem::take(&mut io.hold) {
                    break;
                }
                io.serve_kept(&guard);
            }
            if let Some(b) = io.out.release() {
                self.pool.push(b);
            }
        }
    }
}
