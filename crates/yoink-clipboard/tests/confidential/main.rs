//! Capture against the real OS clipboard.

use std::time::Duration;
use yoink_clipboard::{ClipboardEvent, ClipboardHandle};

cfg_select! {
    any(target_os = "macos", windows) => {
        mod own_process;
        use own_process::OtherProgram;
    }
    _ => {
        mod same_process;
        use same_process::OtherProgram;
    }
}

/// How the other program marks what it copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    Ordinary,
    Confidential,
    /// The second kind that Windows has, which counts by being there at all.
    #[cfg(windows)]
    Unmonitored,
}

const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Time for the watcher to capture what it must not.
///
/// A machine that is slower than this makes the test check less, but never fail.
const SETTLE: Duration = Duration::from_millis(500);

/// How long to wait for something that has to happen.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Password managers mark what they copy as confidential, and such a copy must never be
/// captured.
/// Neither is what yoink writes itself, or it would send every entry back.
#[tokio::test]
#[ignore = "takes over the OS clipboard; run it with `task test:clipboard`"]
async fn only_ordinary_copies_of_others_are_captured() {
    let (handle, mut events) = ClipboardHandle::spawn(POLL_INTERVAL);
    assert!(handle.available());
    let mut other = OtherProgram::new();
    // What is on the clipboard when the watcher starts is never captured, marked or not.
    // It has looked at that before it writes this.
    handle.set_text("ready".to_owned());
    assert!(other.sees("ready"));

    assert!(other.copy("hunter2", Mark::Confidential));
    tokio::time::sleep(SETTLE).await;
    #[cfg(windows)]
    {
        assert!(other.copy("hunter3", Mark::Unmonitored));
        tokio::time::sleep(SETTLE).await;
    }
    assert!(other.copy("an ordinary copy", Mark::Ordinary));
    // The first event is the ordinary copy, so the marked one produced none.
    assert_eq!(
        next_copy(&mut events).await,
        Some(copied("an ordinary copy"))
    );

    handle.set_text("from another device".to_owned());
    handle.set_text("from a third device".to_owned());
    assert!(other.sees("from a third device"));
    tokio::time::sleep(SETTLE).await;
    assert!(other.copy("a second copy", Mark::Ordinary));
    assert_eq!(next_copy(&mut events).await, Some(copied("a second copy")));
}

/// The next copy captured, or `None` when none is within [`TIMEOUT`].
async fn next_copy(
    events: &mut tokio::sync::mpsc::Receiver<ClipboardEvent>,
) -> Option<ClipboardEvent> {
    tokio::time::timeout(TIMEOUT, events.recv()).await.ok()?
}

fn copied(text: &str) -> ClipboardEvent {
    ClipboardEvent::Copied(text.to_owned())
}

/// Tries until it works, which it may not while another program uses the clipboard.
fn eventually(mut attempt: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + TIMEOUT;
    while !attempt() {
        if std::time::Instant::now() > deadline {
            return false;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
    true
}
