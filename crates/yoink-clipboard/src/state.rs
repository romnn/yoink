use crate::ClipboardEvent;

/// Pure emit/suppress decision logic for the clipboard watcher.
///
/// Kept free of any `arboard` or threading concerns so the rules (no echo of
/// `set_text`, deduplication of repeated polls, dropping empty text) can be
/// unit-tested without a display server.
#[derive(Debug, Default)]
pub(crate) struct WatchState {
    /// What the OS clipboard holds as far as the watcher knows: the text it
    /// last saw there or wrote itself. Anything else in it is a new copy.
    pub(crate) current: Option<String>,
}

impl WatchState {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record text that no user copied while the watcher was running, so that
    /// a poll finding it emits nothing: what the clipboard held at startup, and
    /// what the handle writes into it.
    pub(crate) fn seed(&mut self, text: String) {
        self.current = Some(text);
    }

    /// Feed one successfully polled clipboard text; returns the event to
    /// emit, if any.
    pub(crate) fn observe(&mut self, text: String) -> Option<ClipboardEvent> {
        if self.current.as_deref() == Some(text.as_str()) {
            return None;
        }
        let emit = !text.trim().is_empty();
        self.current = Some(text.clone());
        emit.then_some(ClipboardEvent::Copied(text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copied(text: &str) -> ClipboardEvent {
        ClipboardEvent::Copied(text.to_owned())
    }

    #[test]
    fn first_observation_emits() {
        let mut state = WatchState::new();
        assert_eq!(state.observe("hello".into()), Some(copied("hello")));
    }

    #[test]
    fn repeated_observation_is_silent() {
        let mut state = WatchState::new();
        assert_eq!(state.observe("hello".into()), Some(copied("hello")));
        assert_eq!(state.observe("hello".into()), None);
        assert_eq!(state.observe("hello".into()), None);
    }

    #[test]
    fn changed_text_emits_again() {
        let mut state = WatchState::new();
        assert_eq!(state.observe("one".into()), Some(copied("one")));
        assert_eq!(state.observe("two".into()), Some(copied("two")));
        assert_eq!(state.observe("one".into()), Some(copied("one")));
    }

    #[test]
    fn seeded_text_does_not_emit() {
        let mut state = WatchState::new();
        state.seed("preexisting".into());
        assert_eq!(state.observe("preexisting".into()), None);
        assert_eq!(state.observe("fresh".into()), Some(copied("fresh")));
    }

    #[test]
    fn set_text_suppresses_its_own_echo() {
        let mut state = WatchState::new();
        state.seed("remote entry".into());
        assert_eq!(state.observe("remote entry".into()), None);
        // The echo also updates last-observed, so re-polling stays silent.
        assert_eq!(state.observe("remote entry".into()), None);
    }

    #[test]
    fn set_then_user_copies_same_text_later_emits() {
        let mut state = WatchState::new();
        state.seed("foo".into());
        assert_eq!(state.observe("foo".into()), None);
        assert_eq!(state.observe("bar".into()), Some(copied("bar")));
        // The earlier set_text("foo") must not suppress this genuine copy.
        assert_eq!(state.observe("foo".into()), Some(copied("foo")));
    }

    /// Whatever the user copies after a write is a copy, also when it is the text from before the
    /// write and no poll saw the write in between.
    #[test]
    fn a_copy_right_after_a_write_emits() {
        for copied_text in ["before", "other"] {
            let mut state = WatchState::new();
            assert_eq!(state.observe("before".into()), Some(copied("before")));
            state.seed("ours".into());
            assert_eq!(state.observe(copied_text.into()), Some(copied(copied_text)));
            assert_eq!(state.observe("ours".into()), Some(copied("ours")));
        }
    }

    #[test]
    fn empty_text_never_emits() {
        let mut state = WatchState::new();
        assert_eq!(state.observe(String::new()), None);
        assert_eq!(state.observe("   \n\t".into()), None);
    }

    #[test]
    fn whitespace_observation_updates_baseline_without_emitting() {
        let mut state = WatchState::new();
        assert_eq!(state.observe("real".into()), Some(copied("real")));
        assert_eq!(state.observe("  ".into()), None);
        // The clipboard genuinely changed back to "real", so it emits again.
        assert_eq!(state.observe("real".into()), Some(copied("real")));
    }

    #[test]
    fn set_of_empty_text_is_still_swallowed_silently() {
        let mut state = WatchState::new();
        state.seed(String::new());
        assert_eq!(state.observe(String::new()), None);
    }
}
