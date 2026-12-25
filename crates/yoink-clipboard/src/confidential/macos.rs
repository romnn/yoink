use objc2_app_kit::NSPasteboard;
use thiserror::Error;

/// The types <https://nspasteboard.org> names for text that must not be recorded.
const MARKERS: [&str; 2] = [
    "org.nspasteboard.ConcealedType",
    "org.nspasteboard.TransientType",
];

#[derive(Debug, Error)]
pub(super) enum MarkerError {
    #[error("the pasteboard did not list its types")]
    NoTypes,
}

pub(super) fn has_marker() -> Result<bool, MarkerError> {
    let types = NSPasteboard::generalPasteboard()
        .types()
        .ok_or(MarkerError::NoTypes)?;
    Ok(types
        .iter()
        .any(|kind| MARKERS.contains(&kind.to_string().as_str())))
}
