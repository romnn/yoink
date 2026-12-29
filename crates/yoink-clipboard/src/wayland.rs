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
use wl_clipboard_rs::watch::{ClipboardEvent as Selection, ClipboardType, Offer, Watcher};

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

/// How long the app a copy came from may take to hand over the text.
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
            capture(watcher, event_tx);
        });
        while let Ok(Command::SetText(text)) = cmd_rx.recv() {
            write(text);
        }
        stop.cancel();
    });
}

fn write(text: String) {
    if let Err(err) = copy::Options::new().copy_multi(own_copy(text)) {
        tracing::warn!(error = %err, "failed to write text to the Wayland clipboard");
    }
}

/// What yoink puts on the clipboard: `text`, and the format that marks it as its own.
fn own_copy(text: String) -> Vec<MimeSource> {
    vec![
        MimeSource {
            source: Source::Bytes(text.into_bytes().into()),
            mime_type: MimeType::Text,
        },
        MimeSource {
            source: Source::Bytes(Box::default()),
            mime_type: MimeType::Specific(OWN_FORMAT.to_owned()),
        },
    ]
}

/// Reports the copies to share until the watcher is cancelled or the compositor goes away.
fn capture(mut watcher: Watcher, event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>) {
    let mut watch = Watch::new();
    loop {
        let copied = match watcher.next_event() {
            Ok(Some(Selection::Changed {
                mime_types,
                mut offer,
                ..
            })) => watch.changed(&mime_types, |format| read(&mut offer, format)),
            // A cleared clipboard offers nothing.
            Ok(Some(Selection::Cleared { .. })) => watch.changed(&[], |_| None),
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(error = %err, "lost the Wayland clipboard; copies are no longer captured");
                return;
            }
        };
        if let Some(event) = copied {
            deliver(event_tx, event);
        }
    }
}

/// Decides which changes of the clipboard are copies to share.
///
/// A change comes in as the formats it is offered in and a way to read its text, so the rules are
/// tested without a compositor.
struct Watch {
    state: WatchState,
    /// The compositor starts with an event for what was copied before, which is not shared.
    copied_before: bool,
}

impl Watch {
    fn new() -> Self {
        Self {
            state: WatchState::new(),
            copied_before: true,
        }
    }

    /// Takes a change of the clipboard to what is offered in `formats`, and returns the copy to
    /// share if it is one.
    ///
    /// `read` hands over the text in the format it is given, or `None` when it gets none.
    /// It is not called for a confidential copy.
    fn changed(
        &mut self,
        formats: &[String],
        read: impl FnOnce(&str) -> Option<String>,
    ) -> Option<ClipboardEvent> {
        let before = std::mem::take(&mut self.copied_before);
        let offers = |format: &str| formats.iter().any(|offered| offered == format);
        if offers(PASSWORD_MANAGER_HINT_MIME_TYPE) {
            tracing::debug!("not capturing a copy that is confidential");
            return None;
        }
        let format = TEXT_FORMATS.into_iter().find(|format| offers(format))?;
        // An offer that a newer copy has replaced hands over nothing.
        let text = read(format).filter(|text| !text.is_empty())?;
        if before || offers(OWN_FORMAT) {
            self.state.seed(text);
            return None;
        }
        self.state.observe(text)
    }
}

/// Reads the text of a copy in `format`, or returns `None` when it does not arrive as UTF-8 in
/// time.
fn read(offer: &mut Offer<'_>, format: &str) -> Option<String> {
    let pipe = offer
        .receive(format)
        .inspect_err(|err| tracing::warn!(error = %err, "failed to ask for the copied text"))
        .ok()?;
    let bytes = read_to_end(pipe, READ_TIMEOUT)
        .inspect_err(|err| tracing::warn!(error = %err, "failed to read the copied text"))
        .ok()?;
    String::from_utf8(bytes)
        .inspect_err(|err| tracing::warn!(error = %err, "the copied text is not UTF-8"))
        .ok()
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

    const TEXT: &str = "text/plain;charset=utf-8";

    /// A watch that has taken the event the compositor starts with, here for an empty clipboard.
    fn started() -> Watch {
        let mut watch = Watch::new();
        assert_eq!(watch.changed(&[], |_| panic!("nothing to read")), None);
        watch
    }

    /// What `watch` captures when `text` is copied and offered in `formats`.
    fn captured(watch: &mut Watch, formats: &[&str], text: &str) -> Option<ClipboardEvent> {
        let formats: Vec<String> = formats.iter().copied().map(str::to_owned).collect();
        watch.changed(&formats, |_| Some(text.to_owned()))
    }

    fn copied(text: &str) -> ClipboardEvent {
        ClipboardEvent::Copied(text.to_owned())
    }

    #[test]
    fn what_was_copied_before_is_not_captured() {
        let mut watch = Watch::new();
        assert_eq!(captured(&mut watch, &[TEXT], "copied before"), None);
        // Only the first event is about what was copied before.
        let ordinary = "an ordinary copy";
        assert_eq!(
            captured(&mut watch, &[TEXT], ordinary),
            Some(copied(ordinary))
        );
    }

    #[test]
    fn an_ordinary_copy_is_captured() {
        let mut watch = started();
        let ordinary = "an ordinary copy";
        assert_eq!(
            captured(&mut watch, &[TEXT], ordinary),
            Some(copied(ordinary))
        );
    }

    /// Password managers mark what they copy as confidential, and such a copy must never be
    /// captured.
    #[test]
    fn a_confidential_copy_is_not_captured() {
        let mut watch = started();
        let formats = [TEXT, PASSWORD_MANAGER_HINT_MIME_TYPE].map(str::to_owned);
        // Its text is not even read.
        let captured = watch.changed(&formats, |_| panic!("read a confidential copy"));
        assert_eq!(captured, None);
    }

    /// Capturing what yoink writes would send every entry back.
    #[test]
    fn what_yoink_wrote_is_not_captured() {
        let own = "from another device";
        // The write asks for the mark, and the watcher knows a copy with the mark as its own.
        let mark = MimeType::Specific(OWN_FORMAT.to_owned());
        let marked = own_copy(own.to_owned())
            .iter()
            .any(|source| source.mime_type == mark);
        assert!(marked);
        let mut watch = started();
        let text = "an ordinary copy";
        assert_eq!(captured(&mut watch, &[TEXT], text), Some(copied(text)));
        assert_eq!(captured(&mut watch, &[TEXT, OWN_FORMAT], own), None);
        // The write replaced that text, so copying it again is a new copy.
        assert_eq!(captured(&mut watch, &[TEXT], text), Some(copied(text)));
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
