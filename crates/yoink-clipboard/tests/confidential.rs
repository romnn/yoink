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
    }
}

const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Long enough for the watcher to have looked at the clipboard.
const SETTLE: Duration = Duration::from_millis(500);

/// Password managers mark what they copy as confidential, and such a copy must never be
/// captured.
#[tokio::test]
#[ignore = "takes over the OS clipboard; run it with `task test:clipboard`"]
async fn confidential_copies_are_not_captured() {
    let (handle, mut events) = ClipboardHandle::spawn(POLL_INTERVAL);
    assert!(handle.available());
    // What is on the clipboard when the watcher starts is never captured, marked or not.
    tokio::time::sleep(SETTLE).await;

    let mut clipboard = arboard::Clipboard::new().unwrap();
    clipboard
        .set()
        .exclude_from_history()
        .text("hunter2")
        .unwrap();
    tokio::time::sleep(SETTLE).await;
    // Windows has a second kind of marker, which counts by being there at all.
    #[cfg(windows)]
    {
        clipboard
            .set()
            .exclude_from_monitoring()
            .text("hunter3")
            .unwrap();
        tokio::time::sleep(SETTLE).await;
    }
    clipboard.set_text("an ordinary copy").unwrap();

    // The first event is the ordinary copy, so the marked one produced none.
    let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .unwrap();
    assert_eq!(
        event,
        Some(ClipboardEvent::Copied("an ordinary copy".to_owned()))
    );
}
