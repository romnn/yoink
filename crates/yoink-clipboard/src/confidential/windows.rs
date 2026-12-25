use clipboard_win::{ErrorCode, formats::RawData, get_clipboard, is_format_avail, register_format};

/// Mark a copy as confidential by being present at all.
///
/// The second one is older than the Windows clipboard history, and KeePass can be set to use it.
const EXCLUSIONS: [&str; 2] = [
    "ExcludeClipboardContentFromMonitorProcessing",
    "Clipboard Viewer Ignore",
];

/// Hold a 32-bit integer, where zero asks clipboard tools to keep out.
///
/// See <https://learn.microsoft.com/en-us/windows/win32/dataxchg/clipboard-formats#cloud-clipboard-and-clipboard-history-formats>.
const PERMISSIONS: [&str; 2] = ["CanIncludeInClipboardHistory", "CanUploadToCloudClipboard"];

pub(super) fn has_marker() -> Result<bool, ErrorCode> {
    for name in EXCLUSIONS {
        if is_format_avail(format_id(name)?) {
            return Ok(true);
        }
    }
    for name in PERMISSIONS {
        let format = format_id(name)?;
        if !is_format_avail(format) {
            continue;
        }
        let permission: Vec<u8> = get_clipboard(RawData(format))?;
        // Windows may round the size of the data up, so only the integer itself counts.
        if permission.get(..4) == Some(&[0; 4]) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn format_id(name: &str) -> Result<u32, ErrorCode> {
    register_format(name)
        .map(std::num::NonZeroU32::get)
        .ok_or_else(ErrorCode::last_system)
}
