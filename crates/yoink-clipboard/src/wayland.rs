//! The clipboard of a Wayland compositor that lets programs watch it.
//!
//! The compositor announces each copy with the formats it is offered in, so the marker of a
//! confidential copy is known before any of its text is read, and nothing has to be polled.

use std::io;
use std::os::fd::AsFd;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use wl_clipboard_rs::copy::{self, MimeSource, MimeType, Source};
use wl_clipboard_rs::paste::Seat;
use wl_clipboard_rs::utils::PASSWORD_MANAGER_HINT_MIME_TYPE;
use wl_clipboard_rs::watch::{ClipboardEvent as Selection, ClipboardType, Watcher};

use crate::ClipboardEvent;
use crate::state::WatchState;
use crate::worker::{AvailabilityGuard, Command, deliver};

/// The format that marks what yoink itself wrote, so that the watcher can tell it from a copy
/// whatever else happens to the clipboard in between.
const OWN_FORMAT: &str = "application/x-yoink";

/// The formats of plain text, the ones that name its encoding first.
const TEXT_FORMATS: [&str; 5] = [
    "text/plain;charset=utf-8",
    "UTF8_STRING",
    "text/plain",
    "STRING",
    "TEXT",
];

/// See [`Watch::read_timeout`].
const READ_TIMEOUT: Duration = Duration::from_secs(4);

/// Starts watching the clipboard, or returns `None` where no compositor lets programs do that,
/// such as in an X11 session.
pub(crate) fn watcher() -> Option<Watcher> {
    Watcher::new(ClipboardType::Regular, Seat::Unspecified)
        .inspect_err(|err| tracing::debug!(error = %err, "not using the Wayland clipboard"))
        .ok()
}

/// Captures copies and serves writes until every handle is dropped.
///
/// `availability` ends with the watching, also when the compositor goes away before that.
pub(crate) fn run(
    watcher: Watcher,
    cmd_rx: &Receiver<Command>,
    event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>,
    availability: AvailabilityGuard,
) {
    let stop = watcher.cancel_handle();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _availability = availability;
            let mut watch = Watch::new(watcher, READ_TIMEOUT);
            while watch.step(event_tx) {}
        });
        while let Ok(Command::SetText(text)) = cmd_rx.recv() {
            write(text);
        }
        stop.cancel();
    });
}

fn write(text: String) {
    let formats = vec![
        MimeSource {
            source: Source::Bytes(text.into_bytes().into()),
            mime_type: MimeType::Text,
        },
        MimeSource {
            source: Source::Bytes(Box::default()),
            mime_type: MimeType::Specific(OWN_FORMAT.to_owned()),
        },
    ];
    if let Err(err) = copy::Options::new().copy_multi(formats) {
        tracing::warn!(error = %err, "failed to write text to the Wayland clipboard");
    }
}

struct Watch {
    watcher: Watcher,
    state: WatchState,
    /// The compositor starts with an event for what was copied before, which is not shared.
    copied_before: bool,
    /// How long the app a copy came from may take to hand over the text.
    read_timeout: Duration,
}

impl Watch {
    fn new(watcher: Watcher, read_timeout: Duration) -> Self {
        Self {
            watcher,
            state: WatchState::new(),
            copied_before: true,
            read_timeout,
        }
    }

    /// Waits for the next change of the clipboard and reports it if it is a copy to share.
    ///
    /// Returns `false` once the watcher is cancelled or the compositor goes away.
    fn step(&mut self, event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>) -> bool {
        let contents = match self.watcher.next_event() {
            Ok(Some(selection)) => read(selection, self.read_timeout),
            Ok(None) => return false,
            Err(err) => {
                tracing::warn!(error = %err, "lost the Wayland clipboard; copies are no longer captured");
                return false;
            }
        };
        let before = std::mem::take(&mut self.copied_before);
        if let Some(Contents { text, own }) = contents {
            if before || own {
                self.state.seed(text);
            } else if let Some(event) = self.state.observe(text) {
                deliver(event_tx, event);
            }
        }
        true
    }
}

/// The text on the clipboard.
struct Contents {
    text: String,
    /// Whether yoink wrote it.
    own: bool,
}

/// Reads the plain text of a selection, or returns `None` when there is none to share.
fn read(selection: Selection<'_>, timeout: Duration) -> Option<Contents> {
    let Selection::Changed {
        mime_types,
        mut offer,
        ..
    } = selection
    else {
        return None;
    };
    let offers = |format: &str| mime_types.iter().any(|offered| offered == format);
    if offers(PASSWORD_MANAGER_HINT_MIME_TYPE) {
        tracing::debug!("not capturing a copy that is confidential");
        return None;
    }
    let format = TEXT_FORMATS.into_iter().find(|format| offers(format))?;
    let pipe = offer
        .receive(format)
        .inspect_err(|err| tracing::warn!(error = %err, "failed to ask for the copied text"))
        .ok()?;
    let bytes = read_to_end(pipe, timeout)
        .inspect_err(|err| tracing::warn!(error = %err, "failed to read the copied text"))
        .ok()?;
    let text = String::from_utf8(bytes)
        .inspect_err(|err| tracing::warn!(error = %err, "the copied text is not UTF-8"))
        .ok()?;
    // An offer that a newer copy has replaced hands over nothing.
    (!text.is_empty()).then(|| Contents {
        text,
        own: offers(OWN_FORMAT),
    })
}

/// Reads `pipe` to its end, for at most `timeout`.
///
/// The app at the other end may never close it, for example while it is suspended.
fn read_to_end(mut pipe: impl io::Read + AsFd, timeout: Duration) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + timeout;
    let mut bytes = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let left = deadline
            .checked_duration_since(Instant::now())
            .ok_or(io::ErrorKind::TimedOut)?;
        let timeout = Timespec::try_from(left).map_err(io::Error::other)?;
        let readable = rustix::io::retry_on_intr(|| {
            poll(&mut [PollFd::new(&pipe, PollFlags::IN)], Some(&timeout))
        })?;
        if readable == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        // Does not block, as the pipe has something to read or has ended.
        match pipe.read(&mut chunk)? {
            0 => return Ok(bytes),
            length => bytes.extend(chunk.iter().take(length)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use tokio::sync::mpsc;

    /// The same as the test of this name in [`crate::worker`], for a compositor that lets
    /// programs watch the clipboard.
    ///
    /// Each copy is one change, so the watcher takes one step for each.
    #[test]
    #[ignore = "takes over the OS clipboard; run it with `task test:clipboard`"]
    fn only_ordinary_copies_of_others_are_captured() {
        let copy = |text: &str, confidential: bool| {
            let mut options = copy::Options::new();
            options.sensitive(confidential);
            options.copy(Source::Bytes(text.as_bytes().into()), MimeType::Text)
        };
        // However busy the machine is, no copy is given up on.
        let new_watch = || Some(Watch::new(watcher()?, Duration::from_hours(1)));
        let Some(mut first) = new_watch() else {
            eprintln!("skipping: not a Wayland session in which programs can watch the clipboard");
            return;
        };
        copy("copied before", false).unwrap();
        let (event_tx, mut event_rx) = mpsc::channel(1);
        // A copy returns before the compositor has it, so wait until it arrives.
        while first.state.current.as_deref() != Some("copied before") {
            assert!(first.step(&event_tx));
        }
        let _ = event_rx.try_recv();

        let mut watch = new_watch().unwrap();
        let mut captured = || {
            assert!(watch.step(&event_tx));
            event_rx.try_recv().ok()
        };
        assert_eq!(captured(), None);

        copy("hunter2", true).unwrap();
        assert_eq!(captured(), None);
        copy("an ordinary copy", false).unwrap();
        let ordinary = ClipboardEvent::Copied("an ordinary copy".to_owned());
        assert_eq!(captured(), Some(ordinary));

        write("from another device".to_owned());
        assert_eq!(captured(), None);
        copy("a second copy", false).unwrap();
        let second = ClipboardEvent::Copied("a second copy".to_owned());
        assert_eq!(captured(), Some(second));
    }

    /// An app that never hands over its text does not hold up the watcher for good.
    #[test]
    fn a_silent_app_is_given_up_on() {
        let (reader, writer) = io::pipe().unwrap();
        let err = read_to_end(reader, Duration::from_millis(10)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        // Open until here, so the end of the pipe was not what ended the read.
        drop(writer);
    }

    #[test]
    fn the_whole_text_is_read() {
        let (reader, mut writer) = io::pipe().unwrap();
        writer.write_all(b"copied").unwrap();
        drop(writer);
        assert_eq!(
            read_to_end(reader, Duration::from_hours(1)).unwrap(),
            b"copied"
        );
    }
}
