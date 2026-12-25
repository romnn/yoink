use objc2_app_kit::NSPasteboard;
use thiserror::Error;

/// The types <https://nspasteboard.org> names for text that must not be recorded, and those
/// that 1Password and KeeWeb use of their own.
const MARKERS: [&str; 4] = [
    "org.nspasteboard.ConcealedType",
    "org.nspasteboard.TransientType",
    "com.agilebits.onepassword",
    "net.antelle.keeweb",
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
