//! The other program on Linux, which copies through Wayland where yoink watches that.
//!
//! It is part of the test program, because on Linux a program has to keep running to serve what
//! it copied.

use crate::{Mark, eventually};
use arboard::SetExtLinux as _;
use std::io::Read as _;
use wl_clipboard_rs::{copy, paste};

pub(crate) struct OtherProgram {
    /// Serves the last copy in an X11 session, and is not needed on Wayland.
    clipboard: Option<arboard::Clipboard>,
}

impl OtherProgram {
    pub(crate) fn new() -> Self {
        Self { clipboard: None }
    }

    /// Copies `text`, and returns whether that worked.
    pub(crate) fn copy(&mut self, text: &str, mark: Mark) -> bool {
        let confidential = mark == Mark::Confidential;
        eventually(|| {
            let mut options = copy::Options::new();
            options.sensitive(confidential);
            let source = copy::Source::Bytes(text.as_bytes().into());
            if options.copy(source, copy::MimeType::Text).is_ok() {
                return true;
            }
            self.x11().is_some_and(|clipboard| {
                let copy = clipboard.set();
                let copy = if confidential {
                    copy.exclude_from_history()
                } else {
                    copy
                };
                copy.text(text).is_ok()
            })
        })
    }

    /// Waits until the clipboard holds `text`, and returns whether it did in time.
    pub(crate) fn sees(&mut self, text: &str) -> bool {
        eventually(|| {
            let held = paste::get_contents(
                paste::ClipboardType::Regular,
                paste::Seat::Unspecified,
                paste::MimeType::Text,
            );
            if let Ok((mut pipe, _)) = held {
                let mut held = String::new();
                return pipe.read_to_string(&mut held).is_ok() && held == text;
            }
            self.x11()
                .and_then(|clipboard| clipboard.get_text().ok())
                .is_some_and(|held| held == text)
        })
    }

    fn x11(&mut self) -> Option<&mut arboard::Clipboard> {
        if self.clipboard.is_none() {
            self.clipboard = arboard::Clipboard::new().ok();
        }
        self.clipboard.as_mut()
    }
}
