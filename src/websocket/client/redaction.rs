use super::state::ClientState;

const REDACTED: &str = "<redacted>";

impl ClientState {
    /// Server text with every sent auth token masked, in case the server echoes one back.
    pub(crate) fn redact(&self, text: &str) -> String {
        match self.sent_tokens.as_slice() {
            [] => return text.to_owned(),
            [token] => return redact_one(text, token),
            _ => {}
        }
        let mut redacted = String::with_capacity(text.len());
        let mut masked_until = 0;
        // Match against the original text, so overlapping tokens are masked as one span.
        for (start, ch) in text.char_indices() {
            let match_end = self
                .sent_tokens
                .iter()
                .filter(|token| !token.is_empty() && text[start..].starts_with(token.as_str()))
                .map(|token| start + token.len())
                .max();
            if let Some(end) = match_end {
                if start >= masked_until {
                    redacted.push_str(REDACTED);
                }
                masked_until = masked_until.max(end);
            }
            if start >= masked_until {
                redacted.push(ch);
            }
        }
        redacted
    }
}

// Restart one character past each match's start so a token can overlap
// itself. Adjacent matches still need separate markers.
fn redact_one(text: &str, token: &str) -> String {
    let Some(first) = token.chars().next() else {
        return text.to_owned();
    };
    let mut out = String::with_capacity(text.len());
    let mut search = 0;
    let mut masked_until = 0;
    while let Some(offset) = text[search..].find(token) {
        let start = search + offset;
        if start >= masked_until {
            out.push_str(&text[masked_until..start]);
            out.push_str(REDACTED);
        }
        masked_until = start + token.len();
        search = start + first.len_utf8();
    }
    out.push_str(&text[masked_until..]);
    out
}

#[test]
fn single_token_handles_overlap_and_clears_on_reconnect() {
    for (token, text, expected) in [
        ("", "untouched", "untouched"),
        ("ab", "abab", "<redacted><redacted>"),
        ("αβα", "xαβαβαy", "x<redacted>y"),
        ("αα", "ααα", "<redacted>"),
        ("z", "zz", "<redacted><redacted>"),
        ("missing", "short", "short"),
    ] {
        let mut state = ClientState::new();
        state.sent_tokens.push(token.to_owned());
        assert_eq!(state.redact(text), expected);
        state.reset_per_connection();
        assert_eq!(state.redact(text), text);
    }
}
