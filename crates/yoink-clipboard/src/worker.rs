use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::Duration;

use tokio::sync::mpsc::error::TrySendError;

use crate::ClipboardEvent;
use crate::confidential::is_confidential;
use crate::state::WatchState;

pub(crate) enum Command {
    SetText(String),
}

/// Flips the shared availability flag to false when dropped, so *every* way
/// out of the worker thread (normal exit, early return, panic unwind) leaves
/// `ClipboardHandle::available()` truthful.
pub(crate) struct AvailabilityGuard(Arc<AtomicBool>);

impl Drop for AvailabilityGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Body of the dedicated clipboard thread. The `arboard::Clipboard` is
/// created and used exclusively here because it is not usable across threads
/// on every platform. Where a Wayland compositor lets programs watch the
/// clipboard, [`crate::wayland`] takes over instead.
///
/// `init_tx` reports whether the OS clipboard could be opened; `spawn` blocks
/// on it so `available()` is answerable immediately. `available` is the live
/// flag the handle reads; it stays true only while this thread runs with a
/// working clipboard.
pub(crate) fn run(
    cmd_rx: &Receiver<Command>,
    event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>,
    init_tx: &Sender<bool>,
    poll_interval: Duration,
    available: &Arc<AtomicBool>,
) {
    let guard = AvailabilityGuard(available.clone());
    #[cfg(not(any(target_os = "macos", windows)))]
    if let Some(watcher) = crate::wayland::watcher() {
        available.store(true, Ordering::Relaxed);
        let _ = init_tx.send(true);
        crate::wayland::run(watcher, cmd_rx, event_tx, guard);
        return;
    }
    let _guard = guard;
    let mut clipboard = match arboard::Clipboard::new() {
        Ok(clipboard) => {
            available.store(true, Ordering::Relaxed);
            let _ = init_tx.send(true);
            clipboard
        }
        Err(err) => {
            tracing::warn!(
                error = %err,
                "OS clipboard unavailable (headless?); clipboard integration disabled"
            );
            let _ = init_tx.send(false);
            // Stay alive holding `event_tx` so the receiver never yields, and
            // drain ignored writes until every handle is dropped.
            while cmd_rx.recv().is_ok() {}
            return;
        }
    };

    // A zero interval would turn `recv_timeout` into a busy loop.
    let poll_interval = poll_interval.max(Duration::from_millis(1));

    let mut state = start(&mut clipboard);

    // `recv_timeout` doubles as the poll timer: either a command arrives or
    // the timeout elapses and we poll the clipboard. One mechanism, no busy
    // loop and no separate timer.
    loop {
        match cmd_rx.recv_timeout(poll_interval) {
            Ok(Command::SetText(text)) => write(&mut clipboard, &mut state, text),
            Err(RecvTimeoutError::Timeout) => poll(&mut clipboard, &mut state, event_tx),
            // All handles dropped; nothing can reach us anymore.
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}

/// Starts to watch the clipboard.
///
/// Content already there was not copied while we were watching; record it
/// silently so it is not re-shared on launch.
fn start(clipboard: &mut arboard::Clipboard) -> WatchState {
    let mut state = WatchState::new();
    if let Ok(text) = clipboard.get_text() {
        state.seed(text);
    }
    state
}

fn write(clipboard: &mut arboard::Clipboard, state: &mut WatchState, text: String) {
    match clipboard.set_text(text.as_str()) {
        // Only suppress on success: a failed write leaves the
        // clipboard unchanged, so there is no echo to swallow.
        Ok(()) => state.seed(text),
        Err(err) => {
            tracing::warn!(error = %err, "failed to write text to OS clipboard");
        }
    }
}

fn poll(
    clipboard: &mut arboard::Clipboard,
    state: &mut WatchState,
    event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>,
) {
    let text = match clipboard.get_text() {
        Ok(text) => text,
        // On Linux (and others) a clipboard holding non-text content, or
        // nothing at all, surfaces as an error here. That is "no text right
        // now", not a failure worth logging on every tick.
        Err(err) => {
            tracing::trace!(error = %err, "clipboard has no text");
            return;
        }
    };
    let Some(event) = state.observe(text) else {
        return;
    };
    // The markers come from a second look at the clipboard, so they belong to this text only if
    // it is still there afterwards.
    // An app that offers a password for a single paste, for example, is gone by then.
    // Whatever replaced the text is a new copy to the next poll.
    let ClipboardEvent::Copied(text) = &event;
    if is_confidential() || clipboard.get_text().ok().as_ref() != Some(text) {
        tracing::debug!("not capturing a copy that is confidential or already gone");
        return;
    }
    deliver(event_tx, event);
}

/// Hands a copy to the app.
pub(crate) fn deliver(event_tx: &tokio::sync::mpsc::Sender<ClipboardEvent>, event: ClipboardEvent) {
    match event_tx.try_send(event) {
        // Delivered, or the receiver is gone (app shutting down) and we keep
        // serving set_text quietly — both are nothing to do here.
        Ok(()) | Err(TrySendError::Closed(_)) => {}
        // Dropping is better than blocking the clipboard thread forever on a
        // stalled consumer; the entry is lost but the watcher stays live.
        Err(TrySendError::Full(_)) => {
            tracing::warn!("clipboard event channel full; dropping copied text");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tokio::sync::mpsc;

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

    /// The worker's steps against the real OS clipboard, one at a time.
    ///
    /// Everything happens on one thread, since Windows does not let two of one process use the
    /// clipboard, and nothing has to be waited for.
    struct Steps {
        clipboard: arboard::Clipboard,
        state: WatchState,
        event_tx: mpsc::Sender<ClipboardEvent>,
        event_rx: mpsc::Receiver<ClipboardEvent>,
    }

    impl Steps {
        fn start() -> Result<Self, arboard::Error> {
            let mut clipboard = arboard::Clipboard::new()?;
            let state = start(&mut clipboard);
            let (event_tx, event_rx) = mpsc::channel(1);
            Ok(Self {
                clipboard,
                state,
                event_tx,
                event_rx,
            })
        }

        /// Polls until the watcher has seen that the clipboard holds `text`, and returns what it
        /// captured.
        fn captured(&mut self, text: &str) -> Option<ClipboardEvent> {
            assert!(
                eventually(|| {
                    poll(&mut self.clipboard, &mut self.state, &self.event_tx);
                    self.state.current.as_deref() == Some(text)
                }),
                "the clipboard does not hold {text:?}"
            );
            self.event_rx.try_recv().ok()
        }

        /// What the watcher captures when another program copies `text`.
        fn captured_copy(&mut self, text: &str, mark: Mark) -> Option<ClipboardEvent> {
            // Whatever was there before, the text is new.
            self.state.seed(String::new());
            assert!(eventually(|| self.copy(text, mark).is_ok()));
            self.captured(text)
        }

        /// Copies `text` without the watcher knowing, as another program does.
        fn copy(&mut self, text: &str, mark: Mark) -> Result<(), arboard::Error> {
            let copy = self.clipboard.set();
            let copy = match mark {
                Mark::Ordinary => copy,
                Mark::Confidential => copy.exclude_from_history(),
                #[cfg(windows)]
                Mark::Unmonitored => copy.exclude_from_monitoring(),
            };
            copy.text(text)
        }
    }

    /// How the other program marks what it copies.
    #[derive(Clone, Copy)]
    enum Mark {
        Ordinary,
        Confidential,
        /// The second kind that Windows has, which counts by being there at all.
        #[cfg(windows)]
        Unmonitored,
    }

    /// Tries until it works, which it may not while another program uses the clipboard.
    fn eventually(mut attempt: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !attempt() {
            if Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    /// Password managers mark what they copy as confidential, and such a copy must never be
    /// captured.
    /// Neither is what yoink writes itself, or it would send every entry back.
    #[test]
    #[ignore = "takes over the OS clipboard; run it with `task test:clipboard`"]
    fn only_ordinary_copies_of_others_are_captured() {
        // Lives as long as the test, since an X11 program has to serve what it copied.
        let mut before = arboard::Clipboard::new().unwrap();
        assert!(eventually(|| before.set_text("copied before").is_ok()));
        // The watcher only knows what was there before if it could read that at the start.
        let mut steps = Steps::start().unwrap();
        assert!(eventually(|| {
            steps = Steps::start().unwrap();
            steps.state.current.as_deref() == Some("copied before")
        }));
        assert_eq!(steps.captured("copied before"), None);

        assert_eq!(steps.captured_copy("hunter2", Mark::Confidential), None);
        #[cfg(windows)]
        assert_eq!(steps.captured_copy("hunter3", Mark::Unmonitored), None);
        // A copy whose markers cannot be read in time is left alone too, so this may take
        // another try.
        let copied = |text: &str| Some(ClipboardEvent::Copied(text.to_owned()));
        assert!(eventually(|| {
            steps.captured_copy("an ordinary copy", Mark::Ordinary) == copied("an ordinary copy")
        }));

        // The write may fail too, and the clipboard itself shows when it did not.
        let own = "from another device";
        assert!(eventually(|| {
            write(&mut steps.clipboard, &mut steps.state, own.to_owned());
            before.get_text().is_ok_and(|text| text == own)
        }));
        assert_eq!(steps.captured(own), None);
        assert!(eventually(|| {
            steps.captured_copy("a second copy", Mark::Ordinary) == copied("a second copy")
        }));
    }

    /// Holds regardless of whether the host has a clipboard: with one the
    /// loop sees the closed command channel and exits; without one the
    /// degraded drain loop sees it and returns. Either way the guard must
    /// leave the flag false.
    #[test]
    fn worker_exit_flips_available_to_false() {
        // The sender is dropped at once, so the worker finds the command channel closed.
        let (_, cmd_rx) = std::sync::mpsc::channel::<Command>();
        let (event_tx, _event_rx) = tokio::sync::mpsc::channel(1);
        let (init_tx, _init_rx) = std::sync::mpsc::channel();
        let available = Arc::new(AtomicBool::new(true));

        run(
            &cmd_rx,
            &event_tx,
            &init_tx,
            Duration::from_millis(1),
            &available,
        );

        assert!(!available.load(Ordering::SeqCst));
    }

    #[test]
    fn availability_guard_clears_flag_even_on_unwind() {
        let available = Arc::new(AtomicBool::new(true));
        let flag = available.clone();
        let result = std::panic::catch_unwind(move || {
            let _guard = AvailabilityGuard(flag);
            panic!("worker died");
        });
        assert!(result.is_err());
        assert!(!available.load(Ordering::SeqCst));
    }
}
