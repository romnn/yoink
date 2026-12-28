//! The other program on Windows and macOS: this test program, started once more for each step.
//!
//! It has to be a process of its own, because neither system lets two threads of one process use
//! the clipboard at the same time.
//! What it copies stays on the clipboard after it has ended.

use crate::{Mark, eventually};
use std::path::PathBuf;
use std::process::{Command, Stdio};

/// Tells [`other_program`] what to do with [`TEXT`].
const STEP: &str = "YOINK_TEST_CLIPBOARD_STEP";
const TEXT: &str = "YOINK_TEST_CLIPBOARD_TEXT";

pub(crate) struct OtherProgram {
    executable: PathBuf,
}

impl OtherProgram {
    pub(crate) fn new() -> Self {
        Self {
            executable: std::env::current_exe().unwrap_or_default(),
        }
    }

    /// Copies `text`, and returns whether that worked.
    pub(crate) fn copy(&mut self, text: &str, mark: Mark) -> bool {
        let step = match mark {
            Mark::Ordinary => "copy",
            Mark::Confidential => "copy confidential",
            #[cfg(windows)]
            Mark::Unmonitored => "copy unmonitored",
        };
        self.run(step, text)
    }

    /// Waits until the clipboard holds `text`, and returns whether it did in time.
    pub(crate) fn sees(&mut self, text: &str) -> bool {
        self.run("see", text)
    }

    fn run(&self, step: &str, text: &str) -> bool {
        Command::new(&self.executable)
            .args(["--exact", "--ignored", "own_process::other_program"])
            .env(STEP, step)
            .env(TEXT, text)
            .stdout(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }
}

/// Not a test: one step of the other program, which [`OtherProgram`] starts.
#[test]
#[ignore = "takes over the OS clipboard; `only_ordinary_copies_of_others_are_captured` runs it"]
fn other_program() {
    let (Ok(step), Ok(text)) = (std::env::var(STEP), std::env::var(TEXT)) else {
        return;
    };
    let mut clipboard = arboard::Clipboard::new().unwrap();
    assert!(
        eventually(|| match step.as_str() {
            "see" => clipboard.get_text().is_ok_and(|held| held == text),
            "copy" => clipboard.set_text(text.as_str()).is_ok(),
            marked => copy_marked(&mut clipboard, marked, &text),
        }),
        "could not {step} {text:?}"
    );
}

#[cfg(windows)]
fn copy_marked(clipboard: &mut arboard::Clipboard, step: &str, text: &str) -> bool {
    use arboard::SetExtWindows as _;

    let copy = clipboard.set();
    let copy = if step == "copy unmonitored" {
        copy.exclude_from_monitoring()
    } else {
        copy.exclude_from_history()
    };
    copy.text(text).is_ok()
}

/// Marks the copy before the text is there.
///
/// `arboard` does it afterwards, which leaves a moment in which the text looks like any other.
#[cfg(target_os = "macos")]
fn copy_marked(_clipboard: &mut arboard::Clipboard, _step: &str, text: &str) -> bool {
    use objc2_foundation::{NSString, ns_string};

    let pasteboard = objc2_app_kit::NSPasteboard::generalPasteboard();
    pasteboard.clearContents();
    pasteboard.setString_forType(ns_string!(""), ns_string!("org.nspasteboard.ConcealedType"))
        && pasteboard.setString_forType(
            &NSString::from_str(text),
            ns_string!("public.utf8-plain-text"),
        )
}
