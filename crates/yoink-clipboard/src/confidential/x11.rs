use std::time::{Duration, Instant};

use thiserror::Error;
use x11rb::connection::Connection as _;
use x11rb::errors::{ConnectError, ConnectionError, ReplyError, ReplyOrIdError};
use x11rb::protocol::Event;
use x11rb::protocol::xproto::{AtomEnum, ConnectionExt as _, CreateWindowAux, WindowClass};
use x11rb::{COPY_DEPTH_FROM_PARENT, COPY_FROM_PARENT, CURRENT_TIME, NONE};

/// How long the app that owns the clipboard may take to list the formats it offers.
const REPLY_TIMEOUT: Duration = Duration::from_secs(1);

const REPLY_POLL_INTERVAL: Duration = Duration::from_millis(1);

x11rb::atom_manager! {
    Atoms: AtomCookies {
        CLIPBOARD,
        TARGETS,
        // Offered next to the text by KeePassXC, KDE Wallet, Chromium and others.
        PASSWORD_MANAGER_HINT: b"x-kde-passwordManagerHint",
        // The property on our window that the clipboard owner writes its answer to.
        YOINK_OFFERED_FORMATS,
    }
}

#[derive(Debug, Error)]
pub(super) enum MarkerError {
    #[error("failed to connect to the X server")]
    Connect(#[from] ConnectError),
    #[error("the X connection failed")]
    Connection(#[from] ConnectionError),
    #[error("an X request failed")]
    Reply(#[from] ReplyError),
    #[error("failed to create a window")]
    Window(#[from] ReplyOrIdError),
    #[error("the X server has no screen")]
    NoScreen,
    #[error("the app that owns the clipboard did not answer")]
    Timeout,
    #[error("the app that owns the clipboard sent something other than a list of formats")]
    NoList,
}

/// Asks the app that owns the clipboard which formats it offers.
pub(super) fn has_marker() -> Result<bool, MarkerError> {
    let (connection, screen) = x11rb::connect(None)?;
    let atoms = Atoms::new(&connection)?.reply()?;
    let root = connection
        .setup()
        .roots
        .get(screen)
        .ok_or(MarkerError::NoScreen)?
        .root;

    // The answer arrives as a property on a window of ours, which never needs to be shown.
    // The window goes away with the connection.
    let window = connection.generate_id()?;
    connection.create_window(
        COPY_DEPTH_FROM_PARENT,
        window,
        root,
        0,
        0,
        1,
        1,
        0,
        WindowClass::COPY_FROM_PARENT,
        COPY_FROM_PARENT,
        &CreateWindowAux::new(),
    )?;
    connection.convert_selection(
        window,
        atoms.CLIPBOARD,
        atoms.TARGETS,
        atoms.YOINK_OFFERED_FORMATS,
        CURRENT_TIME,
    )?;
    connection.flush()?;

    let deadline = Instant::now() + REPLY_TIMEOUT;
    let answer = loop {
        match connection.poll_for_event()? {
            Some(Event::SelectionNotify(answer)) => break answer,
            Some(_) => {}
            None if Instant::now() >= deadline => return Err(MarkerError::Timeout),
            None => std::thread::sleep(REPLY_POLL_INTERVAL),
        }
    };
    // The clipboard is empty, or its owner does not list formats and so has no marker either.
    if answer.property == NONE {
        return Ok(false);
    }
    let formats = connection
        .get_property(
            false,
            window,
            atoms.YOINK_OFFERED_FORMATS,
            AtomEnum::ANY,
            0,
            u32::MAX,
        )?
        .reply()?;
    let mut formats = formats.value32().ok_or(MarkerError::NoList)?;
    Ok(formats.any(|format| format == atoms.PASSWORD_MANAGER_HINT))
}
