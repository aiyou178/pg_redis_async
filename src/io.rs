//! A continuously driven Tokio runtime in a dedicated OS thread. Bounded
//! channels plus a nonblocking self-pipe wake the PostgreSQL main thread.
use crate::{
    delivery::{self, Failure, Material, Pool, Resolver, Target},
    plan::Wire,
};
use std::{
    collections::HashMap,
    io::{Read, Write},
    os::unix::net::UnixStream,
    sync::{Arc, mpsc},
    thread::JoinHandle,
    time::Duration,
};
use tokio::{sync::mpsc as channel, task::AbortHandle};
pub enum Job {
    #[cfg(test)]
    Panic,
    Connect(Target, Material, i64, Arc<Resolver>),
    Apply(Pool, Target, Vec<(Wire, Vec<String>)>),
}
pub enum Reply {
    Connected(Result<Pool, Failure>),
    Applied(Vec<Result<(), Failure>>, f64),
    Panic,
}
enum Command {
    Run(u64, Job),
    Cancel(u64),
    Stop,
}
pub struct Io {
    tx: channel::Sender<Command>,
    pub rx: mpsc::Receiver<(u64, Reply)>,
    pub wake: UnixStream,
    thread: Option<JoinHandle<()>>,
}
impl Io {
    pub fn new() -> std::io::Result<Self> {
        let (wake, mut signal) = UnixStream::pair()?;
        wake.set_nonblocking(true)?;
        signal.set_nonblocking(true)?;
        let (tx, mut commands) = channel::channel(1024);
        let (results, rx) = mpsc::sync_channel(1024);
        let mask = SignalMask::block()?;
        let thread = std::thread::Builder::new()
            .name("pgra-redis-io".into())
            .spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .max_blocking_threads(16)
                    .build()
                else {
                    return;
                };
                runtime.block_on(async move {
                    use std::task::Poll;
                    enum Event {
                        Command(Option<Command>),
                        Done(Result<(tokio::task::Id, (u64, Reply)), tokio::task::JoinError>),
                    }
                    let mut jobs = tokio::task::JoinSet::new();
                    let mut ids = HashMap::new();
                    let mut handles = HashMap::<u64, AbortHandle>::new();
                    loop {
                        let event = std::future::poll_fn(|cx| {
                            if !jobs.is_empty() {
                                if let Poll::Ready(Some(result)) = jobs.poll_join_next_with_id(cx) {
                                    return Poll::Ready(Event::Done(result));
                                }
                            }
                            commands.poll_recv(cx).map(Event::Command)
                        })
                        .await;
                        match event {
                            Event::Command(Some(Command::Run(id, job))) => {
                                let handle = jobs.spawn(async move {
                                    let result = match job {
                                        #[cfg(test)]
                                        Job::Panic => panic!("injected network task panic"),
                                        Job::Connect(target, material, epoch, resolver) => {
                                            Reply::Connected(
                                                delivery::connect(
                                                    &target, material, epoch, resolver,
                                                )
                                                .await,
                                            )
                                        }
                                        Job::Apply(pool, target, units) => {
                                            let started = std::time::Instant::now();
                                            let result =
                                                delivery::apply_batch(&pool, &target, &units).await;
                                            Reply::Applied(
                                                result,
                                                started.elapsed().as_secs_f64() * 1000.,
                                            )
                                        }
                                    };
                                    (id, result)
                                });
                                ids.insert(handle.id(), id);
                                handles.insert(id, handle);
                            }
                            Event::Command(Some(Command::Cancel(id))) => {
                                if let Some(handle) = handles.remove(&id) {
                                    handle.abort();
                                }
                            }
                            Event::Command(Some(Command::Stop) | None) => break,
                            Event::Done(result) => {
                                let (id, reply) = match result {
                                    Ok((task, (id, reply))) => {
                                        ids.remove(&task);
                                        (id, reply)
                                    }
                                    Err(error) => {
                                        let Some(id) = ids.remove(&error.id()) else {
                                            continue;
                                        };
                                        (id, Reply::Panic)
                                    }
                                };
                                handles.remove(&id);
                                if results.send((id, reply)).is_err() {
                                    break;
                                }
                                let _ = signal.write(&[1]);
                            }
                        }
                    }
                    jobs.abort_all();
                    while jobs.join_next().await.is_some() {}
                });
                runtime.shutdown_timeout(Duration::from_millis(100));
            })?;
        drop(mask);
        Ok(Self {
            tx,
            rx,
            wake,
            thread: Some(thread),
        })
    }
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }
    pub fn submit(&self, id: u64, job: Job) -> bool {
        self.tx.try_send(Command::Run(id, job)).is_ok()
    }
    pub fn cancel(&self, id: u64) {
        let _ = self.tx.try_send(Command::Cancel(id));
    }
    pub fn drain_signal(&mut self) {
        let mut b = [0u8; 256];
        while self.wake.read(&mut b).is_ok_and(|n| n > 0) {}
    }
}
impl Drop for Io {
    fn drop(&mut self) {
        let _ = self.tx.blocking_send(Command::Stop);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

// PostgreSQL's async signal handlers (especially SIGALRM statement timeouts)
// must execute on its main thread. Every Tokio/DNS thread inherits this mask.
struct SignalMask(libc::sigset_t);
impl SignalMask {
    fn block() -> std::io::Result<Self> {
        unsafe {
            let mut set = std::mem::zeroed();
            let mut old = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            for s in [
                libc::SIGHUP,
                libc::SIGINT,
                libc::SIGQUIT,
                libc::SIGTERM,
                libc::SIGUSR1,
                libc::SIGUSR2,
                libc::SIGALRM,
                libc::SIGPIPE,
                libc::SIGCHLD,
            ] {
                libc::sigaddset(&mut set, s);
            }
            let r = libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut old);
            if r != 0 {
                return Err(std::io::Error::from_raw_os_error(r));
            }
            Ok(Self(old))
        }
    }
}
impl Drop for SignalMask {
    fn drop(&mut self) {
        unsafe {
            libc::pthread_sigmask(libc::SIG_SETMASK, &self.0, std::ptr::null_mut());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn network_panic_becomes_a_reply_and_wakes_the_pipe() {
        let mut io = Io::new().unwrap();
        assert!(io.submit(42, Job::Panic));
        let (id, reply) = io.rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(id, 42);
        assert!(matches!(reply, Reply::Panic));
        let mut fd = libc::pollfd {
            fd: std::os::fd::AsRawFd::as_raw_fd(&io.wake),
            events: libc::POLLIN,
            revents: 0,
        };
        assert_eq!(unsafe { libc::poll(&mut fd, 1, 2000) }, 1);
        let mut b = [0u8; 1];
        assert_eq!(io.wake.read(&mut b).unwrap(), 1);
    }
}
