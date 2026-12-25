//! Whether the app a copy came from marked it as confidential.
//!
//! Password managers and browsers put a marker next to a password they copy, so that tools
//! that record or sync the clipboard leave it alone.
//! `arboard` can write these markers but not read them.

cfg_select! {
    target_os = "macos" => {
        mod macos;
        use macos as platform;
    }
    windows => {
        mod windows;
        use windows as platform;
    }
    _ => {
        mod x11;
        use x11 as platform;
    }
}

/// Whether the text now on the clipboard must not be shared.
///
/// True as well when the markers cannot be read: losing a copy is better than sending a
/// password to other devices.
pub(crate) fn is_confidential() -> bool {
    platform::has_marker().unwrap_or_else(|err| {
        tracing::warn!(
            error = ?err,
            "cannot tell whether the copied text is confidential; not sharing it"
        );
        true
    })
}
