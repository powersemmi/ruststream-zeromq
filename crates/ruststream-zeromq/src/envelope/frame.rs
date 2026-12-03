//! The received frames an [`Envelope`](super::Envelope) opens: [`ReceivedFrames`], each
//! [`Frame`] of it, and the [`NameFrame`] a layout reads out of one.
//!
//! They hold the client's own storage: a frame of up to 62 bytes is kept inline and a larger one
//! shares the buffer it was read into, so opening a message copies and allocates nothing.

use std::fmt;
use std::ops::{Bound, Deref, RangeBounds};

use bytes::Bytes;
use omq_tokio::{Message, Payload};

use crate::error::ZmqError;

/// One frame of a received message, read as `&[u8]`.
///
/// A frame of up to 62 bytes is held inline and a larger one shares the buffer it was received
/// into, so taking it out of [`ReceivedFrames`] and keeping it in a delivery copies nothing.
/// [`to_bytes`](Self::to_bytes) turns it into [`Bytes`] where an API asks for them; that copies
/// an inline frame only.
///
/// # Examples
///
/// An envelope that reads one `name payload` frame keeps the payload as a slice of that frame:
///
/// ```
/// use ruststream::{Bytes, HeaderMap};
/// use ruststream_zeromq::envelope::{Envelope, NameFrame, Opened, Pattern, ReceivedFrames, SealError};
/// use ruststream_zeromq::fanout::prelude::*;
/// use ruststream_zeromq::ZmqError;
/// use serde::Deserialize;
///
/// /// One frame: the name, a space, and the payload.
/// #[derive(Debug, Clone, Copy)]
/// struct Spaced;
///
/// impl Envelope for Spaced {
///     type Head = ();
///
///     const NAME: &'static str = "spaced";
///
///     const CARRIES_HEADERS: bool = false;
///
///     fn open(&self, _pattern: Pattern, mut frames: ReceivedFrames) -> Result<Opened<()>, ZmqError> {
///         let frame = frames.pop_front().unwrap_or_default();
///         let Some(at) = frame.iter().position(|&byte| byte == b' ') else {
///             return Ok(Opened::new(NameFrame::default(), (), frame));
///         };
///         let name = NameFrame::new(frame.slice(..at))?;
///         Ok(Opened::new(name, (), frame.slice(at + 1..)))
///     }
///
///     fn headers(_head: &()) -> Result<HeaderMap, ZmqError> {
///         Ok(HeaderMap::new())
///     }
///
///     fn seal(
///         &self,
///         _pattern: Pattern,
///         name: &str,
///         headers: &HeaderMap,
///         payload: Bytes,
///         frames: &mut Vec<Bytes>,
///     ) -> Result<(), SealError> {
///         if let Some((header, _)) = headers.iter().next() {
///             return Err(SealError::new(format!("header {header:?} has no place in the frame")));
///         }
///         frames.push([name.as_bytes(), b" ", &payload].concat().into());
///         Ok(())
///     }
/// }
///
/// #[derive(Deserialize)]
/// struct Tick {
///     price: u64,
/// }
///
/// #[subscriber("ticks")]
/// async fn record(tick: &Tick) -> HandlerOutcome {
///     tracing::info!(tick.price, "recorded");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let ticks = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")).envelope(Spaced);
///     RustStream::new(AppInfo::new("recorder", "0.1.0")).with_broker(ticks, |b| b.include(record))
/// }
/// ```
#[derive(Clone, Default)]
pub struct Frame(Payload);

impl Frame {
    /// The bytes of the frame.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }

    /// The part of the frame `range` covers, sharing its storage: an inline frame stays inline,
    /// a larger one is sliced without copying.
    ///
    /// # Panics
    ///
    /// Panics when `range` reaches past the end of the frame, as slicing a `[u8]` does.
    #[must_use]
    pub fn slice(&self, range: impl RangeBounds<usize>) -> Self {
        let start = match range.start_bound() {
            Bound::Included(&start) => start,
            Bound::Excluded(&start) => start + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&end) => end + 1,
            Bound::Excluded(&end) => end,
            Bound::Unbounded => self.len(),
        };
        if start == 0 && end == self.len() {
            return self.clone();
        }
        self.0.as_chunk().map_or_else(
            || Self(Payload::from_slice(&self.as_bytes()[start..end])),
            |chunk| Self::from(chunk.slice(start..end)),
        )
    }

    /// The frame as [`Bytes`]: shared with the frame where it is held in a buffer, copied where
    /// it is held inline.
    #[must_use]
    pub fn to_bytes(&self) -> Bytes {
        self.0.as_bytes()
    }

    /// Turns the frame into [`Bytes`], copying it only where it is held inline.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0.into_bytes()
    }
}

impl Deref for Frame {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl From<Bytes> for Frame {
    fn from(bytes: Bytes) -> Self {
        Self(Payload::from_bytes(bytes))
    }
}

impl From<&'static [u8]> for Frame {
    fn from(bytes: &'static [u8]) -> Self {
        Self(Payload::from_static(bytes))
    }
}

impl From<Payload> for Frame {
    fn from(payload: Payload) -> Self {
        Self(payload)
    }
}

impl PartialEq for Frame {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Frame {}

impl PartialEq<[u8]> for Frame {
    fn eq(&self, other: &[u8]) -> bool {
        self.as_bytes() == other
    }
}

impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Bytes::copy_from_slice(self.as_bytes()), f)
    }
}

/// The name of a received message: a [`Frame`] checked to be UTF-8, empty for a layout that
/// carries none.
///
/// The check runs once, in [`NameFrame::new`], so a delivery reads its name as `&str` without
/// checking again.
///
/// # Examples
///
/// See [`Frame`]: an envelope reads the name out of the frame that carries it.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct NameFrame(Frame);

impl NameFrame {
    /// The name `frame` holds.
    ///
    /// # Errors
    ///
    /// Returns [`ZmqError::Wire`] when the frame is not UTF-8.
    pub fn new(frame: Frame) -> Result<Self, ZmqError> {
        std::str::from_utf8(&frame)
            .map_err(|_| ZmqError::Wire("the name frame must be UTF-8".into()))?;
        Ok(Self(frame))
    }

    /// The name as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        // Checked by `new`, the only way in; the frame is immutable after that, so this cannot
        // fail. Re-checking a name costs a scan of its bytes, never an allocation.
        std::str::from_utf8(&self.0).unwrap_or_default()
    }
}

impl fmt::Debug for NameFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for NameFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The frames of a received message, in the order they arrived, without the identity frame a
/// ROUTER puts in front of a request.
///
/// An [`Envelope`](super::Envelope) takes them apart with [`pop_front`](Self::pop_front) or
/// iterates them as [`Frame`]s, each moved out without copying.
///
/// # Examples
///
/// See [`Frame`], whose envelope opens a message of one frame.
#[derive(Clone, Default)]
pub struct ReceivedFrames(Message);

impl ReceivedFrames {
    pub(crate) const fn new(message: Message) -> Self {
        Self(message)
    }

    /// How many frames are left.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no frame is left.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The frame at `index`, borrowed.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&[u8]> {
        self.0.part_slice(index)
    }

    /// Takes the first frame out.
    pub fn pop_front(&mut self) -> Option<Frame> {
        self.0.pop_front_payload().map(Frame)
    }
}

impl Iterator for ReceivedFrames {
    type Item = Frame;

    fn next(&mut self) -> Option<Frame> {
        self.pop_front()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len(), Some(self.len()))
    }
}

impl ExactSizeIterator for ReceivedFrames {}

impl From<Vec<Bytes>> for ReceivedFrames {
    fn from(frames: Vec<Bytes>) -> Self {
        Self(Message::multipart(frames))
    }
}

impl fmt::Debug for ReceivedFrames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries((0..self.len()).filter_map(|index| self.get(index)))
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slice_of_a_large_frame_shares_its_buffer() {
        let buffer = Bytes::from(vec![7_u8; 512]);
        let frame = Frame::from(buffer.clone());
        let slice = frame.slice(100..300);
        assert_eq!(slice.len(), 200);
        assert_eq!(
            slice.to_bytes().as_ptr(),
            buffer[100..].as_ptr(),
            "the slice points into the frame's buffer"
        );
    }

    #[test]
    fn a_slice_of_an_inline_frame_reads_its_bytes() {
        let mut frames = ReceivedFrames::from(vec![Bytes::from_static(b"orders 42")]);
        let frame = frames.pop_front().expect("one frame");
        assert_eq!(&*frame.slice(..6), b"orders");
        assert_eq!(&*frame.slice(7..), b"42");
        assert_eq!(&*frame.slice(..), b"orders 42");
    }

    #[test]
    fn a_name_that_is_not_utf8_is_refused() {
        let refused = NameFrame::new(Frame::from(&b"\xff"[..])).expect_err("not UTF-8");
        assert!(refused.to_string().contains("UTF-8"), "{refused}");
        assert_eq!(
            NameFrame::new(Frame::from(&b"jobs"[..]))
                .expect("UTF-8")
                .as_str(),
            "jobs"
        );
    }

    #[test]
    fn frames_come_out_in_order() {
        let frames = ReceivedFrames::from(vec![
            Bytes::from_static(b"name"),
            Bytes::new(),
            Bytes::from(vec![1_u8; 100]),
        ]);
        assert_eq!(frames.len(), 3);
        assert_eq!(frames.get(0), Some(&b"name"[..]));
        let collected: Vec<Vec<u8>> = frames.map(|frame| frame.to_vec()).collect();
        assert_eq!(collected, [b"name".to_vec(), Vec::new(), vec![1_u8; 100]]);
    }
}
