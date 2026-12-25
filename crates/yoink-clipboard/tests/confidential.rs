//! Capture against the real OS clipboard.

use std::time::Duration;
use yoink_clipboard::{ClipboardEvent, ClipboardHandle};

cfg_select! {
    target_os = "macos" => {
        use arboard::SetExtApple as _;
    }
    windows => {
        use arboard::SetExtWindows as _;
    }
    _ => {
        use arboard::SetExtLinux as _;
        use wl_clipboard_rs::copy::{MimeType, Options, Source};
    }
}

/// Another program that copies text, through Wayland where yoink watches that.
struct OtherProgram {
    /// Serves the last copy in an X11 session, and is not needed on Wayland.
    clipboard: Option<arboard::Clipboard>,
}

impl OtherProgram {
    fn copy(&mut self, text: &str, confidential: bool) -> Result<(), arboard::Error> {
        #[cfg(not(any(target_os = "macos", windows)))]
        {
            let mut options = Options::new();
            options.sensitive(confidential);
            let source = Source::Bytes(text.as_bytes().into());
            if options.copy(source, MimeType::Text).is_ok() {
                return Ok(());
            }
        }
        let clipboard = match &mut self.clipboard {
            Some(clipboard) => clipboard,
            None => self.clipboard.insert(arboard::Clipboard::new()?),
        };
        let copy = clipboard.set();
        let copy = if confidential {
            copy.exclude_from_history()
        } else {
            copy
        };
        copy.text(text)
    }
}

const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Long enough for the watcher to have looked at the clipboard.
const SETTLE: Duration = Duration::from_millis(500);

/// Password managers mark what they copy as confidential, and such a copy must never be
/// captured.
/// Neither is what yoink writes itself, or it would send every entry back.
#[tokio::test]
#[ignore = "takes over the OS clipboard; run it with `task test:clipboard`"]
async fn only_ordinary_copies_of_others_are_captured() {
    let (handle, mut events) = ClipboardHandle::spawn(POLL_INTERVAL);
    assert!(handle.available());
    // What is on the clipboard when the watcher starts is never captured, marked or not.
    tokio::time::sleep(SETTLE).await;

    let mut other = OtherProgram { clipboard: None };
    other.copy("hunter2", true).unwrap();
    tokio::time::sleep(SETTLE).await;
    // Windows has a second kind of marker, which counts by being there at all.
    #[cfg(windows)]
    {
        arboard::Clipboard::new()
            .unwrap()
            .set()
            .exclude_from_monitoring()
            .text("hunter3")
            .unwrap();
        tokio::time::sleep(SETTLE).await;
    }
    other.copy("an ordinary copy", false).unwrap();
    // The first event is the ordinary copy, so the marked one produced none.
    assert_eq!(
        next_copy(&mut events).await,
        Some(copied("an ordinary copy"))
    );

    handle.set_text("from another device".to_owned());
    handle.set_text("from a third device".to_owned());
    tokio::time::sleep(SETTLE).await;
    other.copy("a second copy", false).unwrap();
    assert_eq!(next_copy(&mut events).await, Some(copied("a second copy")));
}

/// The next copy captured, or `None` when none is within ten seconds.
async fn next_copy(
    events: &mut tokio::sync::mpsc::Receiver<ClipboardEvent>,
) -> Option<ClipboardEvent> {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .ok()?
}

fn copied(text: &str) -> ClipboardEvent {
    ClipboardEvent::Copied(text.to_owned())
}
