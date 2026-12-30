//! The loopback address of a test that has to name it before anything listens on it.
//!
//! A port the system picks and a test releases may be picked again before the test binds it, for a
//! connection of another test among others. So these ports come from below the ranges the system
//! picks from (32768 up on Linux, 49152 up on macOS), and each one is handed out once.

use std::net::TcpListener;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use omq_tokio::Socket;

const FIRST: u16 = 20_000;
const BLOCKS: u16 = 46;
const BLOCK: u16 = 256;

/// The ports of this run: a block no other run of the suite takes while this one lives, because
/// the block's first port stays bound until the process ends.
struct Block {
    held: TcpListener,
    taken: AtomicU16,
}

static RUN: LazyLock<Block> = LazyLock::new(|| {
    let held = (0..BLOCKS)
        .find_map(|block| TcpListener::bind(("127.0.0.1", FIRST + block * BLOCK)).ok())
        .expect("a free block of loopback ports");
    Block {
        held,
        taken: AtomicU16::new(1),
    }
});

/// A loopback address no other call gets, in this run or in one beside it. Nothing listens on it
/// until the test binds it, so it also serves a test that needs an address with nobody there.
pub(crate) fn address() -> String {
    let first = RUN.held.local_addr().expect("the held port").port();
    let port = std::iter::repeat_with(|| RUN.taken.fetch_add(1, Ordering::Relaxed))
        .take_while(|&taken| taken < BLOCK)
        .map(|taken| first + taken)
        // A program outside the suite may hold a port of the block.
        .find(|&port| TcpListener::bind(("127.0.0.1", port)).is_ok())
        .expect("a port left in the block of this run");
    format!("tcp://127.0.0.1:{port}")
}

/// Closes a raw peer and returns once its address can be bound again.
///
/// `Socket::close` does not linger by default, and then returns while the listener is still open.
pub(crate) async fn release(socket: Socket) {
    socket
        .close_with_linger(Some(Duration::from_secs(5)))
        .await
        .expect("the peer closes");
}
