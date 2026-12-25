use clipboard_win::{ErrorCode, formats::RawData, get_clipboard, is_format_avail, register_format};

/// Marks a copy as confidential by being present at all.
const EXCLUDE_FROM_MONITORS: &str = "ExcludeClipboardContentFromMonitorProcessing";

/// Hold a 32-bit integer, where zero asks clipboard tools to keep out.
///
/// See <https://learn.microsoft.com/en-us/windows/win32/dataxchg/clipboard-formats#cloud-clipboard-and-clipboard-history-formats>.
const PERMISSIONS: [&str; 2] = ["CanIncludeInClipboardHistory", "CanUploadToCloudClipboard"];

pub(super) fn has_marker() -> Result<bool, ErrorCode> {
    if is_format_avail(format_id(EXCLUDE_FROM_MONITORS)?) {
        return Ok(true);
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
