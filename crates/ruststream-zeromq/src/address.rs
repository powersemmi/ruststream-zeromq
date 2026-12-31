//! When a listening address the client gave up is free.
//!
//! The client answers a close, and an unbind, once it has told its listening task to stop. It gives
//! the task a fraction of a second and answers either way, so a task whose thread was preempted
//! may still hold the address when the answer arrives.

use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::PathBuf;
use std::time::Duration;

use omq_tokio::Endpoint as WireEndpoint;
#[cfg(unix)]
use omq_tokio::IpcPath;
use omq_tokio::endpoint::Host;
use tokio::net::TcpSocket;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::time::{Instant, sleep};

/// The longest a given up address is waited for.
pub(crate) const FREE_WAIT: Duration = Duration::from_secs(1);

/// The pause before the second look at an address, doubled before every look after it. Nothing
/// wakes a waiter when a listener goes, so it looks again: soon at first, because what holds the
/// address is a preempted thread, and ever less often, because on an ipc path a look is a
/// connection, and another process that took the path should get about ten of them in the second,
/// not two hundred.
const FIRST_PAUSE: Duration = Duration::from_millis(5);

/// Waits until nothing listens on `address`, the one a listener of this crate took,
/// [`FREE_WAIT`] at most. An address that is free costs one look and no wait.
///
/// # Cancel safety
///
/// Cancel safe: nothing is held between two looks.
pub(crate) async fn wait_free(address: &WireEndpoint) {
    if !in_use(address).await {
        return;
    }
    let until = Instant::now() + FREE_WAIT;
    let mut pause = FIRST_PAUSE;
    loop {
        // The last pause is what is left of the limit.
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        sleep(pause.min(left)).await;
        if !in_use(address).await {
            return;
        }
        pause = pause.saturating_mul(2);
    }
    tracing::warn!(
        %address,
        "the address is still in use, perhaps by another process already"
    );
}

/// Whether something listens on `address`. A look that cannot tell answers no: there is nothing
/// to wait for then.
async fn in_use(address: &WireEndpoint) -> bool {
    match address {
        WireEndpoint::Tcp {
            host: Host::Ip(ip),
            port,
        } => bind_alone(SocketAddr::new(*ip, *port))
            .is_err_and(|err| err.kind() == io::ErrorKind::AddrInUse),
        #[cfg(unix)]
        WireEndpoint::Ipc(path) => connects(path).await,
        _ => false,
    }
}

/// Binds `address` without listening, and drops the socket before it returns.
///
/// Refused while something listens there, and not by the connections a gone listener left. A
/// connection would tell the same, and would leave an empty peer at whoever listens there.
///
/// The socket is gone before the caller's task ends, so whoever of this broker listens next never
/// meets it. On macOS another process that binds the address in the microseconds it is open is
/// refused.
fn bind_alone(address: SocketAddr) -> io::Result<()> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    // As the client's listener sets it. On Windows the flag lets a second socket take a port
    // that is being listened on.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(address)
}

/// Whether anyone accepts on the path. A bind would not tell: it needs the file gone, and would
/// leave one of its own.
#[cfg(unix)]
async fn connects(path: &IpcPath) -> bool {
    let path = match path {
        IpcPath::Filesystem(path) => path.clone(),
        // A leading NUL names the abstract namespace of Linux.
        IpcPath::Abstract(name) => PathBuf::from(format!("\0{name}")),
        _ => return false,
    };
    match UnixStream::connect(path).await {
        Ok(_) => true,
        // A listener whose queue of pending connections is full.
        Err(err) => err.kind() == io::ErrorKind::WouldBlock,
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::{Debug, Write as _};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, LazyLock, Mutex, PoisonError};
    use std::thread;
    use std::time::Duration;

    use omq_tokio::Endpoint as WireEndpoint;
    use tokio::time::Instant;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Dispatch, Event, Level, Metadata, Subscriber};

    use super::{FREE_WAIT, wait_free};

    const HELD: Duration = Duration::from_millis(200);

    /// Every warning this thread logs.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<String>>>);

    impl Log {
        fn lines(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            write!(self.0, " {}={value:?}", field.name()).expect("a string takes the field");
        }
    }

    impl Subscriber for Log {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            *metadata.level() <= Level::WARN
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(line.0);
        }

        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    /// With one subscriber alone, `tracing` asks only the thread that first reaches a log line
    /// whether anyone listens, so a test beside the capturing one could silence it.
    static BESIDE: LazyLock<Dispatch> = LazyLock::new(|| Dispatch::new(Log::default()));

    fn tcp_holder() -> (TcpListener, WireEndpoint) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
        let port = listener.local_addr().expect("a bound listener").port();
        let address = format!("tcp://127.0.0.1:{port}");
        (listener, address.parse().expect("an endpoint"))
    }

    /// A path of its own, short enough for a unix socket.
    #[cfg(unix)]
    fn ipc_path(name: &str) -> (std::path::PathBuf, WireEndpoint) {
        let path = std::env::temp_dir().join(format!("zq-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let address = format!("ipc://{}", path.display());
        (path, address.parse().expect("an endpoint"))
    }

    /// Holds `listener` for [`HELD`] while the address is waited for.
    async fn waits_out(listener: impl Send + 'static, address: &WireEndpoint) {
        let let_go = Arc::new(AtomicBool::new(false));
        let started = Instant::now();
        let holder = thread::spawn({
            let let_go = Arc::clone(&let_go);
            move || {
                thread::sleep(HELD);
                let_go.store(true, Ordering::SeqCst);
                drop(listener);
            }
        });
        wait_free(address).await;
        assert!(
            let_go.load(Ordering::SeqCst),
            "{address}: returned while the address was held, after {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < FREE_WAIT,
            "{address}: {:?}",
            started.elapsed()
        );
        holder.join().expect("the holder ends");
    }

    #[tokio::test]
    async fn a_tcp_address_is_waited_for_until_its_listener_lets_go() {
        let (listener, address) = tcp_holder();
        waits_out(listener, &address).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_ipc_address_is_waited_for_until_its_listener_lets_go() {
        let (path, address) = ipc_path("held");
        let listener = std::os::unix::net::UnixListener::bind(&path).expect("a free path");
        waits_out(listener, &address).await;
        std::fs::remove_file(path).expect("the file the listener left");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_abstract_ipc_address_is_waited_for_until_its_listener_lets_go() {
        use std::os::linux::net::SocketAddrExt as _;
        use std::os::unix::net::{SocketAddr, UnixListener};

        let name = format!("zq-abstract-{}", std::process::id());
        let address = format!("ipc://@{name}").parse().expect("an endpoint");
        let abstract_name = SocketAddr::from_abstract_name(&name).expect("a name");
        let listener = UnixListener::bind_addr(&abstract_name).expect("a free name");
        waits_out(listener, &address).await;
        let started = Instant::now();
        wait_free(&address).await;
        assert!(started.elapsed() < HELD, "{address}: free, yet waited for");
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_that_is_never_let_go_is_given_up_at_the_limit_with_a_warning() {
        LazyLock::force(&BESIDE);
        let log = Log::default();
        let _capturing = tracing::subscriber::set_default(log.clone());
        let (_listener, address) = tcp_holder();
        let started = Instant::now();
        wait_free(&address).await;
        let waited = started.elapsed();
        assert!(waited >= FREE_WAIT, "gave up after {waited:?}");
        assert!(waited < FREE_WAIT * 2, "gave up after {waited:?}");
        let lines = log.lines();
        assert!(
            lines.len() == 1 && lines[0].contains("still in use"),
            "{lines:?}"
        );
    }

    // The clock is paused: any wait at all moves it.
    #[tokio::test(start_paused = true)]
    async fn a_free_address_is_not_waited_for() {
        LazyLock::force(&BESIDE);
        // A test beside this one may take a port just dropped, so three ports are tried.
        let mut at_once = false;
        for _ in 0..3 {
            let log = Log::default();
            let _capturing = tracing::subscriber::set_default(log.clone());
            let (listener, address) = tcp_holder();
            drop(listener);
            let started = Instant::now();
            wait_free(&address).await;
            at_once = started.elapsed() == Duration::ZERO && log.lines().is_empty();
            if at_once {
                break;
            }
        }
        assert!(at_once, "three dropped ports were all waited for");

        let log = Log::default();
        let _capturing = tracing::subscriber::set_default(log.clone());
        let mut free: Vec<WireEndpoint> = vec!["inproc://nobody".parse().expect("an endpoint")];
        #[cfg(unix)]
        let left = {
            let (path, address) = ipc_path("left");
            drop(std::os::unix::net::UnixListener::bind(&path).expect("a free path"));
            free.push(address);
            free.push(ipc_path("never").1);
            path
        };
        for address in &free {
            let started = Instant::now();
            wait_free(address).await;
            assert_eq!(started.elapsed(), Duration::ZERO, "{address}");
        }
        #[cfg(unix)]
        std::fs::remove_file(left).expect("the file the listener left");
        assert_eq!(log.lines(), Vec::<String>::new());
    }
}
