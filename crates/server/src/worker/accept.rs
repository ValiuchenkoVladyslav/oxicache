//! Accepting on the workers: each listener is polled on one worker's ring,
//! which accepts what is waiting, each connection under a slot of the
//! connection limit taken first, and deals the connections out to all the
//! workers in turn. At the limit a listener waits for a slot
//! ([`ConnLimit`](crate::ConnLimit)) and peers wait in its backlog.

use std::io;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use io_uring::{opcode, types};
use oxicache_core::epoch::Guard;
use tracing::warn;

use super::{Cmd, FrontId, LISTEN, NewConn, UNLISTEN, Waker, Worker, user_data};
use crate::tcp::{Acceptor, Permit};

/// Connections a listener accepts in a row before its poll is armed again,
/// so a flood of them does not hold up the worker's other connections.
const ACCEPT_BATCH: usize = 64;
/// Pause after a failed `accept`, so fd exhaustion does not spin the loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
/// A listener warns of failed accepts this often at most: out of fds, they
/// fail on every retry.
const ACCEPT_WARN_EVERY: Duration = Duration::from_secs(60);

/// A listener a worker accepts connections for.
pub(super) struct Listening {
    acceptor: Acceptor,
    /// Its poll for a connection to accept is in flight.
    polling: bool,
    /// After a failed accept: poll again then.
    retry: Option<Instant>,
    /// When a failed accept was last warned of.
    warned: Option<Instant>,
    /// Being stopped: its poll is being cancelled, and `stopped` is told
    /// once that is done.
    cancelling: bool,
    stopped: Option<mpsc::Sender<()>>,
}

impl Worker {
    /// Start accepting `acceptor`'s connections.
    pub(super) fn listen(&mut self, acceptor: Acceptor) {
        let l = Listening {
            acceptor,
            polling: false,
            retry: None,
            warned: None,
            cancelling: false,
            stopped: None,
        };
        let li = match self.listeners.iter().position(Option::is_none) {
            Some(li) => {
                self.listeners[li] = Some(l);
                li
            }
            None => {
                self.listeners.push(Some(l));
                self.listeners.len() - 1
            }
        };
        self.poll_listener(li);
    }

    /// Stop accepting `front`'s connections, and tell `done` once its
    /// listener is no longer used.
    pub(super) fn stop_listening(&mut self, front: FrontId, done: mpsc::Sender<()>) {
        match self.listener_of(front) {
            Some(li) => self.unlisten(li, Some(done)),
            None => drop(done.send(())),
        }
    }

    /// Stop accepting on every listener (the worker is exiting).
    pub(super) fn stop_all_listening(&mut self) {
        for li in 0..self.listeners.len() {
            if self.listeners[li].is_some() {
                self.unlisten(li, None);
            }
        }
    }

    /// `front`'s listener was handed the slot it waited for: accept. A
    /// listener that stopped meanwhile drops it: the slot goes to the next
    /// in line.
    pub(super) fn admitted(&mut self, front: FrontId, permit: Permit, guard: &Guard) {
        if let Some(li) = self.listener_of(front) {
            self.listeners[li]
                .as_mut()
                .expect("a listener")
                .acceptor
                .admitted(permit);
            self.accept(li, guard);
        }
    }

    /// The worker is through with what there was to do when `front`'s
    /// listener last accepted: wait for the next connection.
    pub(super) fn resume_listening(&mut self, front: FrontId) {
        if let Some(li) = self.listener_of(front) {
            self.poll_listener(li);
        }
    }

    /// When a listener whose accept failed is next polled again.
    pub(super) fn next_retry(&self) -> Option<Instant> {
        self.listeners
            .iter()
            .flatten()
            .filter_map(|l| l.retry)
            .min()
    }

    /// The listener of `front` that is not being stopped, if any.
    fn listener_of(&self, front: FrontId) -> Option<usize> {
        self.listeners.iter().position(|l| {
            l.as_ref()
                .is_some_and(|l| !l.cancelling && l.acceptor.front() == front)
        })
    }

    /// Wait for a connection on listener `li`.
    fn poll_listener(&mut self, li: usize) {
        let l = self.listeners[li].as_mut().expect("a listener");
        let sqe = opcode::PollAdd::new(types::Fd(l.acceptor.fd()), libc::POLLIN as u32)
            .build()
            .user_data(user_data(LISTEN, li as u32, 0));
        // SAFETY: names no buffer; the listener's fd is closed only once
        // this poll has completed (see `unlisten`).
        unsafe { self.ring.push(&sqe) };
        self.inflight += 1;
        l.polling = true;
    }

    pub(super) fn on_listen(&mut self, li: usize, res: i32, guard: &Guard) {
        let l = self.listeners[li].as_mut().expect("a listener");
        l.polling = false;
        if l.cancelling || self.exiting {
            return self.unlisten(li, None);
        }
        if res < 0 {
            warn!(error = %io::Error::from_raw_os_error(-res), "waiting for connections failed");
            l.retry = Some(self.now + ACCEPT_BACKOFF);
            return;
        }
        self.accept(li, guard);
    }

    /// Accept what is waiting on listener `li`, each connection under a
    /// slot of the connection limit taken first, and deal them out to the
    /// workers in turn; then poll for more. At the limit the listener waits
    /// for a slot (`Cmd::Admitted`), and peers wait in its backlog.
    ///
    /// That poll waits its turn behind the completions the kernel holds for
    /// this worker, by way of the mailbox. The kernel hands over a few of them
    /// at a time (20, Linux 6.13), and a listener with peers waiting is
    /// ready at once: polled right away, it would bring in new connections
    /// faster than those there are get served, for as long as peers come.
    fn accept(&mut self, li: usize, guard: &Guard) {
        for n in 0..ACCEPT_BATCH {
            let l = self.listeners[li].as_mut().expect("a listener");
            // Only a waiting connection queues the listener for a slot.
            if n > 0 && !l.acceptor.waiting() {
                break;
            }
            let front = l.acceptor.front();
            let mailbox = &self.mailbox;
            if !l.acceptor.admit(|| Waker {
                mailbox: mailbox.clone(),
                front,
            }) {
                return;
            }
            match l.acceptor.accept() {
                Ok(Some(new)) => self.deal(new, guard),
                Ok(None) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if l.warned.is_none_or(|t| self.now >= t + ACCEPT_WARN_EVERY) {
                        l.warned = Some(self.now);
                        warn!(error = %e, "accept failed, retrying");
                    }
                    l.retry = Some(self.now + ACCEPT_BACKOFF);
                    return;
                }
            }
        }
        let front = self.listeners[li]
            .as_ref()
            .expect("a listener")
            .acceptor
            .front();
        self.mailbox.send(Cmd::Resume(front));
    }

    /// Serve `new` on the next worker in turn.
    fn deal(&mut self, new: NewConn, guard: &Guard) {
        let i = self.peers.next.fetch_add(1, Ordering::Relaxed) % self.peers.mailboxes.len();
        if i == self.index {
            self.adopt(new, guard);
        } else {
            self.peers.mailboxes[i].send(Cmd::Conn(new));
        }
    }

    /// Poll again the listeners whose accept failed a while ago.
    pub(super) fn retry_accepts(&mut self) {
        for li in 0..self.listeners.len() {
            if let Some(l) = &mut self.listeners[li]
                && l.retry.is_some_and(|t| t <= self.now)
            {
                l.retry = None;
                self.poll_listener(li);
            }
        }
    }

    /// Stop accepting on listener `li`: out of the queue for a slot, its
    /// poll cancelled, and once that has completed, its fd closed and
    /// `done` told.
    fn unlisten(&mut self, li: usize, done: Option<mpsc::Sender<()>>) {
        let l = self.listeners[li].as_mut().expect("a listener");
        l.acceptor.stop();
        if done.is_some() {
            l.stopped = done;
        }
        if l.polling {
            if !l.cancelling {
                l.cancelling = true;
                let sqe = opcode::AsyncCancel::new(user_data(LISTEN, li as u32, 0))
                    .build()
                    .user_data(user_data(UNLISTEN, li as u32, 0));
                // SAFETY: names no buffer.
                unsafe { self.ring.push(&sqe) };
                self.inflight += 1;
            }
            // `on_listen` comes back here once the poll has completed.
            return;
        }
        let l = self.listeners[li].take().expect("a listener");
        // Dropped first: the fd is closed before the caller hears.
        drop(l.acceptor);
        if let Some(done) = l.stopped {
            let _ = done.send(());
        }
    }
}
