//! The clipboard of a Wayland compositor that lets programs watch it.
//!
//! The compositor announces each copy with the formats it is offered in, so the marker of a
//! confidential copy is known before any of its text is read, and nothing has to be polled.

use std::io;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

use parking_lot::Mutex;
use wl_clipboard_rs::copy::{self, MimeType, Source};
use wl_clipboard_rs::paste::Seat;
use wl_clipboard_rs::utils::PASSWORD_MANAGER_HINT_MIME_TYPE;
use wl_clipboard_rs::watch::{ClipboardEvent as Selection, ClipboardType, Watcher};

use crate::ClipboardEvent;
use crate::state::WatchState;
use crate::worker::{AvailabilityGuard, Command, deliver};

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
    let state = Mutex::new(WatchState::new());
    let stop = watcher.cancel_handle();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _availability = availability;
            watch(watcher, &state, event_tx);
        });
        while let Ok(Command::SetText(text)) = cmd_rx.recv() {
            let source = Source::Bytes(text.as_bytes().into());
            // The watcher may see the write before it is recorded, so it waits for the lock.
            let mut state = state.lock();
            match copy::Options::new().copy(source, MimeType::Text) {
                Ok(()) => state.record_set(text),
                Err(err) => {
                    tracing::warn!(error = %err, "failed to write text to the Wayland clipboard");
                }
            }
        }
        stop.cancel();
    });
}

/// Reports each copy until the watcher is cancelled or the compositor goes away.
fn watch(
    mut watcher: Watcher,
    state: &Mutex<WatchState>,
    event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>,
) {
    // The first event is what was copied before the watcher started, which is not shared.
    let mut copied_before = true;
    loop {
        let text = match watcher.next_event() {
            Ok(Some(selection)) => text_of(selection),
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(error = %err, "lost the Wayland clipboard; copies are no longer captured");
                return;
            }
        };
        let before = std::mem::take(&mut copied_before);
        let Some(text) = text else {
            continue;
        };
        let mut state = state.lock();
        if before {
            state.seed(text);
        } else if let Some(event) = state.observe(text) {
            deliver(event_tx, event);
        }
    }
}

/// Reads the plain text of a selection, or returns `None` when there is none to share.
fn text_of(selection: Selection<'_>) -> Option<String> {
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
    let bytes = read_to_end(pipe)
        .inspect_err(|err| tracing::warn!(error = %err, "failed to read the copied text"))
        .ok()?;
    String::from_utf8(bytes)
        .inspect_err(|err| tracing::warn!(error = %err, "the copied text is not UTF-8"))
        .ok()
}

/// Reads `pipe` to its end, for at most [`READ_TIMEOUT`].
///
/// The app at the other end may never close it, for example while it is suspended.
fn read_to_end(mut pipe: impl io::Read + Send + 'static) -> io::Result<Vec<u8>> {
    let (done, read) = mpsc::channel();
    std::thread::Builder::new()
        .name("yoink-paste".to_owned())
        .spawn(move || {
            let mut bytes = Vec::new();
            let result = pipe.read_to_end(&mut bytes).map(|_| bytes);
            // The receiver is gone once the time is up.
            done.send(result).ok();
        })?;
    read.recv_timeout(READ_TIMEOUT).unwrap_or_else(|err| {
        Err(match err {
            RecvTimeoutError::Timeout => io::ErrorKind::TimedOut.into(),
            RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe.into(),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::read_to_end;
    use std::io::{self, Write as _};

    /// An app that never hands over its text does not hold up the watcher for good.
    #[test]
    fn a_silent_app_is_given_up_on() {
        let (reader, writer) = io::pipe().unwrap();
        let err = read_to_end(reader).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        // Open until here, so the end of the pipe was not what ended the read.
        drop(writer);
    }

    #[test]
    fn the_whole_text_is_read() {
        let (reader, mut writer) = io::pipe().unwrap();
        writer.write_all(b"copied").unwrap();
        drop(writer);
        assert_eq!(read_to_end(reader).unwrap(), b"copied");
    }
}
