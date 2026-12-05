//! Own pages only (see `docs/design/web-ui.md`): with the public UI off
//! and the admin UI on, on an instance whose hostname is a domain name,
//! `/` is the account
//! holders' sign-in, and a signed-in account holder may
//! open their own account's page and the pages of the lists they own, and
//! no other public page.
//!
//! The sign-in is the account holders' sign-in ([`crate::privacy`]); a
//! completed one starts a session here instead of a change grant.
//! Sessions are held in memory only: a restart ends every one, and
//! nothing records who looked. The cookie holds a random value; the store
//! is keyed by its SHA-256.
//!
//! Logged: nothing about a session. Never logged: a DID, a cookie.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, HeaderValue};
use farsight_core::Did;
use farsight_core::config::Config;

use crate::common::{read_cookie, sha256};

/// The session cookie.
pub const COOKIE: &str = "farsight_self";
/// A session not used for this long ends.
pub const IDLE: Duration = Duration::from_secs(12 * 3600);
/// A session this old ends, however recently it was used.
pub const ABSOLUTE: Duration = Duration::from_secs(7 * 24 * 3600);
/// Sessions held at once; a new one beyond it ends the oldest.
pub const MAX_SESSIONS: usize = 10_000;

/// Whether the mode is in force: the public UI is off, the instance has a
/// web UI at all (the admin UI is on: with neither, the instance is API
/// only), and `server.hostname` is a domain name, which the sign-in
/// needs (it has no loopback mode). A function of the config alone.
pub fn live(cfg: &Config) -> bool {
    !cfg.access.public_ui
        && cfg.access.admin_ui
        && crate::oauth::hosted_possible(&cfg.server.hostname.to_ascii_lowercase())
}

#[derive(Debug, Clone)]
struct Session {
    did: Did,
    created: Instant,
    used: Instant,
}

/// The sessions, in memory only.
#[derive(Debug)]
pub struct Sessions {
    map: Mutex<HashMap<[u8; 32], Session>>,
    idle: Duration,
    absolute: Duration,
    cap: usize,
}

impl Default for Sessions {
    fn default() -> Self {
        Sessions::new(IDLE, ABSOLUTE, MAX_SESSIONS)
    }
}

impl Sessions {
    /// A store with the given lifetimes and size.
    pub fn new(idle: Duration, absolute: Duration, cap: usize) -> Sessions {
        Sessions {
            map: Mutex::new(HashMap::new()),
            idle,
            absolute,
            cap: cap.max(1),
        }
    }

    /// Starts a session for `did` under the cookie value `cookie`.
    pub fn start(&self, cookie: &str, did: Did, now: Instant) {
        let mut m = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if m.len() >= self.cap {
            m.retain(|_, s| self.alive(s, now));
        }
        while m.len() >= self.cap {
            let Some(oldest) = m.iter().min_by_key(|(_, s)| s.created).map(|(k, _)| *k) else {
                break;
            };
            m.remove(&oldest);
        }
        m.insert(
            sha256(cookie),
            Session {
                did,
                created: now,
                used: now,
            },
        );
    }

    fn alive(&self, s: &Session, now: Instant) -> bool {
        now.saturating_duration_since(s.used) <= self.idle
            && now.saturating_duration_since(s.created) <= self.absolute
    }

    /// The account of the session under `cookie`, which counts as a use;
    /// `None` for an unknown or ended session (an ended one is removed).
    pub fn get(&self, cookie: &str, now: Instant) -> Option<Did> {
        let key = sha256(cookie);
        let mut m = self.map.lock().unwrap_or_else(|e| e.into_inner());
        let alive = self.alive(m.get(&key)?, now);
        if !alive {
            m.remove(&key);
            return None;
        }
        let s = m.get_mut(&key)?;
        s.used = now;
        Some(s.did.clone())
    }

    /// Ends the session under `cookie`, if there is one.
    pub fn end(&self, cookie: &str) {
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&sha256(cookie));
    }

    /// Sessions held now, ended ones not yet removed included.
    pub fn len(&self) -> usize {
        self.map.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Whether no session is held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The account signed in on this request, when the mode is in force.
pub fn signed_in(sessions: &Sessions, cfg: &Config, headers: &HeaderMap) -> Option<Did> {
    if !live(cfg) {
        return None;
    }
    let cookie = read_cookie(headers, COOKIE)?;
    sessions.get(&cookie, Instant::now())
}

/// The session cookie: `Path=/`, `HttpOnly`, **`SameSite=Lax`**, so that
/// a link to one's own page from another site arrives signed in. Every
/// request it rides on is a read; the one write, sign-out, checks the
/// origin. `value = None` clears it.
pub fn cookie(value: Option<&str>, secure: bool) -> HeaderValue {
    let mut c = match value {
        Some(v) => format!(
            "{COOKIE}={v}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}",
            ABSOLUTE.as_secs()
        ),
        None => format!("{COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"),
    };
    if secure {
        c.push_str("; Secure");
    }
    HeaderValue::from_str(&c).expect("cookie is ASCII")
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

    fn did(s: &str) -> Did {
        Did::parse(s).unwrap()
    }

    #[test]
    fn a_session_names_its_own_account_until_it_ends() {
        let s = Sessions::default();
        let t0 = Instant::now();
        s.start("ca", did(A), t0);
        s.start("cb", did(B), t0);
        assert_eq!(s.get("ca", t0).unwrap().as_str(), A);
        assert_eq!(s.get("cb", t0).unwrap().as_str(), B);
        assert!(s.get("nope", t0).is_none());
        s.end("ca");
        assert!(s.get("ca", t0).is_none());
        assert_eq!(s.get("cb", t0).unwrap().as_str(), B);
    }

    #[test]
    fn a_session_ends_when_idle_or_too_old() {
        let s = Sessions::new(Duration::from_secs(10), Duration::from_secs(25), 8);
        let t0 = Instant::now();
        s.start("c", did(A), t0);
        // Used within the idle time, again and again...
        assert!(s.get("c", t0 + Duration::from_secs(9)).is_some());
        assert!(s.get("c", t0 + Duration::from_secs(18)).is_some());
        // ...until it is too old.
        assert!(s.get("c", t0 + Duration::from_secs(26)).is_none());
        assert!(s.is_empty());
        s.start("d", did(A), t0);
        assert!(s.get("d", t0 + Duration::from_secs(11)).is_none());
    }

    #[test]
    fn the_store_is_capped_oldest_out() {
        let s = Sessions::new(IDLE, ABSOLUTE, 3);
        let t0 = Instant::now();
        for i in 0..5u64 {
            s.start(&format!("c{i}"), did(A), t0 + Duration::from_millis(i));
        }
        assert_eq!(s.len(), 3);
        let now = t0 + Duration::from_secs(1);
        assert!(s.get("c0", now).is_none());
        assert!(s.get("c1", now).is_none());
        assert!(s.get("c4", now).is_some());
    }

    #[test]
    fn the_mode_is_the_public_ui_off_on_a_domain() {
        let mut c = Config::default();
        c.server.hostname = "farsight.example".into();
        assert!(!c.access.public_ui);
        assert!(live(&c));
        let mut on = c.clone();
        on.access.public_ui = true;
        assert!(!live(&on));
        // Neither UI: API only.
        let mut api = c.clone();
        api.access.admin_ui = false;
        assert!(!live(&api));
        for host in ["127.0.0.1", "farsight", "farsight.example:8080"] {
            let mut h = c.clone();
            h.server.hostname = host.into();
            assert!(!live(&h), "{host}");
        }
    }

    #[test]
    fn cookie_attributes() {
        assert_eq!(
            cookie(Some("v"), true),
            "farsight_self=v; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800; Secure"
        );
        assert_eq!(
            cookie(None, false),
            "farsight_self=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
        );
    }
}
