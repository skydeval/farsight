//! Profile cards (see `docs/design/api.md` and
//! `docs/design/web-ui.md`): `GET /card/{did}`, the HTML fragment the
//! script shows when the pointer rests on an account in a row, or the
//! link takes keyboard focus.
//!
//! A card shows what the network publishes about the account and nothing
//! Farsight stores: the avatar, the verified handle, the DID and when the
//! DID was created. In order:
//!
//! 1. the per-address class (`public_ui_card`); over it: 429;
//! 2. one status lookup, with the account's opt-out: an account this
//!    instance does not hold, does not show, or whose holder withheld its
//!    pages (`public_optouts`) gets the same 404 and nothing is fetched
//!    for it. A complete card is kept for five minutes, so a cache in
//!    front of Farsight may serve one for that long after an opt-out;
//! 3. the process-wide budget (`public_ui.card_rps` / `card_burst`): with
//!    none left the *short card* is returned and nothing is fetched;
//! 4. the fetches, through the safe client (see
//!    `docs/design/security.md`), with one deadline for the whole card
//!    and no retry: the PLC audit log (or the did:web document), then
//!    the handle's forward resolution and the profile record side by
//!    side. With a lodestar instance (`backfill.lodestar_url`, see
//!    `docs/design/lodestar.md`) a did:plc's account is read from it
//!    instead, in one request that also brings the handle's
//!    verification; the audit log and the forward resolution are read
//!    only when it cannot answer;
//! 5. the fragment. A part whose fetch failed is left out.
//!
//! **The avatar is never fetched by the server.** The fragment names an
//! image the visitor's browser fetches, only while
//! `public_ui.show_avatars` is on: by default a thumbnail on Bluesky's
//! image service; with `public_ui.avatar_thumbnails` off, the blob on
//! the account's own PDS, and then only for an `https` endpoint the
//! safe client has just read the profile record from.
//!
//! Two things are stored: the verified handle (`handle_cache`) and which
//! image the profile uses (`avatar_cache`, the blob's CID, read again
//! after a day). The image itself is never stored or fetched.
//!
//! With the public UI off, in own-pages-only mode ([`crate::selfview`]),
//! `GET /card/{did}` answers only a signed-in account holder, only for
//! their own account, `no-store, private`; anything else is the 404.
//!
//! `GET /admin/card/{did}` serves the same fragment to a signed-in admin
//! from the admin tables ([`admin_route`]). It differs in three ways:
//! without a valid session it is the bare 404 of an unknown path —
//! never a redirect, because the caller is a script and a
//! redirect would put the sign-in page into the card; the withheld rule
//! is not applied (the operator's tables show those accounts); and every
//! answer is `no-store, private`. It draws on the same per-address class
//! and the same process-wide budget as the public cards.

use std::sync::Arc;
use std::time::{Duration, Instant};

use askama::Template;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use farsight_api::clientip::ClientIp;
use farsight_api::ratelimit::Class;
use farsight_core::config::{AdminAuth, Config};
use farsight_core::net::{OutboundClient, SafeClient};
use farsight_core::{Did, DidMethod};
use farsight_storage::handles::Cached;
use farsight_storage::queries;
use serde_json::Value;
use url::Url;

use super::handles::{self, claimed_handle};
use super::metrics::{self as m, Page};
use super::text::{Stamp, clean};
use super::{Cache, client_addr, finish, parse_did};
use crate::pages::WebState;

/// The deadline of all of a card's fetches together.
pub const CARD_DEADLINE: Duration = Duration::from_secs(3);
/// Bucket key of the process-wide card budget.
pub const BUDGET_KEY: &str = "process";
/// How long a complete card may be reused by a browser or an edge cache.
pub const FULL_CARD_MAX_AGE: u32 = 300;
/// Longest avatar CID accepted, in characters.
pub const MAX_CID: usize = 128;

/// How a card request ended (`farsight_public_ui_cards_total`). One per
/// request that reached the card: the first that applies, in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Over the per-address class, or no process budget left: nothing was
    /// fetched.
    RateLimited,
    /// The PLC audit log could not be read in time: no creation date.
    PlcTimeout,
    /// Another fetch failed or timed out (the did:web document, the
    /// handle's resolution, the profile record): that part is left out.
    PdsFailed,
    /// Complete, without an image because `show_avatars` is off.
    AvatarsDisabled,
    /// Complete: every part was read, the image included when the
    /// account has one.
    Served,
}

impl Outcome {
    /// Every outcome.
    pub const ALL: [Outcome; 5] = [
        Outcome::Served,
        Outcome::RateLimited,
        Outcome::PlcTimeout,
        Outcome::PdsFailed,
        Outcome::AvatarsDisabled,
    ];

    /// The `outcome` label of `farsight_public_ui_cards_total`.
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Served => "served",
            Outcome::RateLimited => "rate_limited",
            Outcome::PlcTimeout => "plc_timeout",
            Outcome::PdsFailed => "pds_failed",
            Outcome::AvatarsDisabled => "avatars_disabled",
        }
    }
}

/// The profile-card fragment: the HTML the page's script fetches and
/// shows when an account's link is hovered or focused.
#[derive(Debug, Template)]
#[template(path = "public_card.html")]
struct CardView {
    did: String,
    handle: Option<String>,
    /// The image: the blob on the account's PDS, or its thumbnail on
    /// Bluesky's image service.
    avatar: Option<String>,
    /// A neutral circle where the image would be, so that cards with and
    /// without one have the same shape.
    placeholder: bool,
    /// The "DID created" line is shown.
    created_line: bool,
    created: Option<Stamp>,
    /// `unknown` (did:web) or `unavailable` (the fetch failed).
    created_words: &'static str,
    note: Option<&'static str>,
    /// The host of the account's PDS, as its identity names it, if it
    /// is one a browser may be pointed at ([`public_host`]). Not printed
    /// in the card: the account page's header reads it, and the list
    /// page's script fetches the list's image from it.
    pds_host: Option<String>,
}

/// What the identity fetch says about an account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Identity {
    /// `createdAt` of the first entry of the PLC audit log.
    pub created: Option<DateTime<Utc>>,
    /// The handle the account claims.
    pub claim: Option<String>,
    /// Its PDS endpoint, as written.
    pub pds: Option<String>,
    /// The handle's verification, when the identity was read from a
    /// lodestar instance that could say ([`handles::from_lodestar`]).
    pub verified: Option<(handles::Outcome, handles::Verified, Option<DateTime<Utc>>)>,
}

/// Reads a PLC audit log: the creation time from the first entry, and
/// the handle claim and PDS endpoint from the operation of the last entry
/// that is not nullified. `None` when the log cannot be read or that
/// operation is a tombstone.
pub fn read_audit_log(body: &[u8]) -> Option<Identity> {
    let log: Value = serde_json::from_slice(body).ok()?;
    let entries = log.as_array()?;
    let created = entries
        .first()?
        .get("createdAt")?
        .as_str()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&Utc))?;
    let op = entries
        .iter()
        .rev()
        .find(|e| e["nullified"].as_bool() != Some(true))?
        .get("operation")?;
    let (claim, pds) = op_claims(op)?;
    Some(Identity {
        created: Some(created),
        claim,
        pds,
        verified: None,
    })
}

/// One handle or host an account's PLC log has held, and since when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    /// The handle, or the host of the PDS endpoint.
    pub value: String,
    /// `createdAt` of the log entry that set it.
    pub since: DateTime<Utc>,
}

/// The handles and hosts of a PLC audit log, each in the order the
/// account took them: the last is the one it has now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogHistory {
    /// Handles the log's operations named. They are the account's claims
    /// at the time; nothing here was verified.
    pub handles: Vec<Held>,
    /// Hosts of the PDS endpoints the operations named.
    pub hosts: Vec<Held>,
}

/// The handle claim and PDS endpoint of one PLC operation; `None` for a
/// tombstone or an operation of an unknown shape.
fn op_claims(op: &Value) -> Option<(Option<String>, Option<String>)> {
    Some(match op["type"].as_str()? {
        "plc_tombstone" => return None,
        // The legacy operation carries a bare handle and a service URL.
        "create" => (
            op["handle"]
                .as_str()
                .map(str::to_ascii_lowercase)
                .filter(|h| farsight_core::did::is_valid_hostname(h)),
            op["service"].as_str().map(str::to_owned),
        ),
        _ => (
            claimed_handle(op),
            op["services"]["atproto_pds"]["endpoint"]
                .as_str()
                .map(str::to_owned),
        ),
    })
}

/// Reads a PLC audit log as a history: every change of handle and of
/// host among the entries that are not nullified, oldest first. An entry
/// that repeats the value before it adds nothing. `None` when the log
/// cannot be read.
pub fn read_history(body: &[u8]) -> Option<LogHistory> {
    let log: Value = serde_json::from_slice(body).ok()?;
    let mut out = LogHistory::default();
    for e in log.as_array()? {
        if e["nullified"].as_bool() == Some(true) {
            continue;
        }
        let Some(since) = e["createdAt"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc))
        else {
            continue;
        };
        let Some((claim, pds)) = op_claims(&e["operation"]) else {
            continue;
        };
        let host = pds
            .as_deref()
            .and_then(|p| Url::parse(p).ok())
            .and_then(|u| u.host_str().map(str::to_owned));
        for (list, value) in [(&mut out.handles, claim), (&mut out.hosts, host)] {
            if let Some(value) = value
                && list.last().is_none_or(|h| h.value != value)
            {
                list.push(Held { value, since });
            }
        }
    }
    Some(out)
}

/// What the History tab of an account page can show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum History {
    /// The log, read.
    Log(LogHistory),
    /// The account is not a did:plc: there is no log to read.
    NoLog,
    /// The budget had nothing left, or the directory did not answer.
    Unavailable,
}

/// Most pages of `/account/{did}/history` read for one History tab.
pub const HISTORY_PAGES: usize = 5;

/// A lodestar history, newest first, as the History tab's lists: oldest
/// first, a repeated value adding nothing, a PDS reduced to its host.
pub fn lodestar_history(changes: &[farsight_core::lodestar::Change]) -> LogHistory {
    let mut out = LogHistory::default();
    for c in changes.iter().rev() {
        let host = c
            .pds
            .as_deref()
            .and_then(|p| Url::parse(p).ok())
            .and_then(|u| u.host_str().map(str::to_owned));
        for (list, value) in [
            (&mut out.handles, c.handle_claim.clone()),
            (&mut out.hosts, host),
        ] {
            if let Some(value) = value
                && list.last().is_none_or(|h| h.value != value)
            {
                list.push(Held {
                    value,
                    since: c.changed_at,
                });
            }
        }
    }
    out
}

/// The account's history from the lodestar instance, up to
/// [`HISTORY_PAGES`] pages by `deadline`; `None` when there is none or
/// it cannot answer.
async fn history_from_lodestar(
    st: &WebState,
    cfg: &Config,
    did: &Did,
    deadline: tokio::time::Instant,
) -> Option<LogHistory> {
    use farsight_core::lodestar;
    let base = lodestar::base(&cfg.backfill.lodestar_url)?;
    let mut changes = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..HISTORY_PAGES {
        let url = lodestar::history_url(base, did, cursor.as_deref())?;
        let r = tokio::time::timeout_at(deadline, st.safe.get(&url))
            .await
            .ok()?
            .ok()?;
        let (page, next) = lodestar::read_history(r.status, &r.body)?;
        changes.extend(page);
        match next {
            Some(n) => cursor = Some(n),
            None => return Some(lodestar_history(&changes)),
        }
    }
    // More changes than the pages read: the oldest are left out.
    Some(lodestar_history(&changes))
}

/// Reads the account's history for its History tab, through the safe
/// client, under the card budget and the card deadline: from the lodestar
/// instance if there is one and it answers, else the PLC audit log in one
/// request.
pub async fn history(st: &WebState, cfg: &Config, did: &Did) -> History {
    if did.method() != DidMethod::Plc {
        return History::NoLog;
    }
    let budget = Class::PublicCardBudget.limit(cfg, None);
    if st
        .api
        .limiter
        .check(Class::PublicCardBudget, BUDGET_KEY, budget)
        .is_err()
    {
        return History::Unavailable;
    }
    let deadline = tokio::time::Instant::now() + CARD_DEADLINE;
    if farsight_core::lodestar::base(&cfg.backfill.lodestar_url).is_some() {
        let lodestar_deadline = deadline.min(tokio::time::Instant::now() + handles::LODESTAR_WAIT);
        let found = history_from_lodestar(st, cfg, did, lodestar_deadline).await;
        m::lodestar_read(found.is_some());
        if let Some(h) = found {
            return History::Log(h);
        }
    }
    let Ok(url) = Url::parse(&format!(
        "{}/{}/log/audit",
        cfg.backfill.plc_url.trim_end_matches('/'),
        did.as_str()
    )) else {
        return History::Unavailable;
    };
    match tokio::time::timeout_at(deadline, st.safe.get(&url)).await {
        Ok(Ok(r)) if r.status == 200 => {
            read_history(&r.body).map_or(History::Unavailable, History::Log)
        }
        _ => History::Unavailable,
    }
}

/// Reads a did:web document. There is no creation time to read.
pub fn read_did_document(body: &[u8]) -> Option<Identity> {
    let doc: Value = serde_json::from_slice(body).ok()?;
    let pds = doc["service"].as_array().and_then(|s| {
        s.iter()
            .find(|s| {
                s["id"]
                    .as_str()
                    .is_some_and(|id| id.ends_with("#atproto_pds"))
            })
            .and_then(|s| s["serviceEndpoint"].as_str())
            .map(str::to_owned)
    });
    Some(Identity {
        created: None,
        claim: claimed_handle(&doc),
        pds,
        verified: None,
    })
}

/// Last labels of names that are only ever resolved inside a private
/// network.
const PRIVATE_SUFFIXES: [&str; 10] = [
    "local",
    "localhost",
    "localdomain",
    "internal",
    "intranet",
    "lan",
    "home",
    "corp",
    "private",
    "arpa",
];

/// Whether `host` is a name a visitor's browser may be pointed at: a
/// domain name of two or more labels, not an IP address, and not under a
/// suffix that exists only inside private networks. An account's
/// identity is written by the account, so its "server" can be any text:
/// `192.168.1.1`, `printer`, `nas.local`. A page that named such a host
/// in an image address would make every visitor's browser knock on
/// their own network.
pub fn public_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    farsight_core::did::is_valid_hostname(&host)
        && host
            .rsplit('.')
            .next()
            .is_some_and(|tld| !PRIVATE_SUFFIXES.contains(&tld))
}

/// The PDS endpoint as a base an image may be named on: an `https` URL
/// with a [`public_host`] and no userinfo, query or fragment.
pub fn avatar_base(endpoint: &str) -> Option<Url> {
    let u = Url::parse(endpoint).ok()?;
    (u.scheme() == "https"
        && u.host_str().is_some_and(public_host)
        && u.username().is_empty()
        && u.password().is_none()
        && u.query().is_none()
        && u.fragment().is_none())
    .then_some(u)
}

/// Whether `s` has the shape of a CID as records write it: base32
/// multibase, at most [`MAX_CID`] characters.
pub fn is_cid(s: &str) -> bool {
    (8..=MAX_CID).contains(&s.len())
        && s.starts_with('b')
        && s.bytes().all(|b| matches!(b, b'a'..=b'z' | b'2'..=b'7'))
}

fn xrpc(base: &Url, method: &str, pairs: &[(&str, &str)]) -> Option<Url> {
    let mut u = Url::parse(&format!(
        "{}/xrpc/{method}",
        base.as_str().trim_end_matches('/')
    ))
    .ok()?;
    u.query_pairs_mut().extend_pairs(pairs);
    Some(u)
}

/// The avatar CID of a `getRecord` response for the profile record.
pub fn avatar_cid(body: &[u8]) -> Option<String> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let cid = v["value"]["avatar"]["ref"]["$link"].as_str()?;
    is_cid(cid).then(|| cid.to_owned())
}

/// How long a stored answer about an account's avatar is used before
/// its profile record is read again.
pub const AVATAR_FRESH: Duration = Duration::from_secs(24 * 3600);

/// Where Bluesky's image service names a thumbnail of a blob.
pub const THUMBNAILS: &str = "https://cdn.bsky.app/img/avatar_thumbnail/plain";

/// The address of the thumbnail of blob `cid` of `did` on Bluesky's
/// image service.
pub fn thumbnail_url(did: &Did, cid: &str) -> Option<String> {
    if !is_cid(cid) {
        return None;
    }
    let mut u = Url::parse(THUMBNAILS).ok()?;
    u.path_segments_mut()
        .ok()?
        .push(did.as_str())
        .push(&format!("{cid}@jpeg"));
    Some(u.into())
}

/// The address a visitor's browser loads an avatar from: the thumbnail
/// on Bluesky's image service with `public_ui.avatar_thumbnails`, else
/// the blob on the account's own server, if that is one an image may be
/// named on.
pub fn avatar_url(cfg: &Config, did: &Did, endpoint: Option<&str>, cid: &str) -> Option<String> {
    if cfg.public_ui.avatar_thumbnails {
        return thumbnail_url(did, cid);
    }
    let base = endpoint.and_then(avatar_base)?;
    xrpc(
        &base,
        "com.atproto.sync.getBlob",
        &[("did", did.as_str()), ("cid", cid)],
    )
    .map(String::from)
}

/// What reading an account's profile record says about its avatar.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Avatar {
    /// This blob.
    Cid(String),
    /// The profile has none, or there is no profile record.
    None,
    /// Nothing to go by: no endpoint, or the answer came from elsewhere.
    Unusable,
}

/// Reads the avatar CID from the account's profile record. `Err`: the
/// fetch failed.
async fn read_avatar(
    safe: &SafeClient,
    did: &Did,
    endpoint: Option<&str>,
    deadline: tokio::time::Instant,
) -> Result<Avatar, ()> {
    let Some(base) = endpoint.and_then(|e| Url::parse(e).ok()) else {
        return Ok(Avatar::Unusable);
    };
    let Some(url) = xrpc(
        &base,
        "com.atproto.repo.getRecord",
        &[
            ("repo", did.as_str()),
            ("collection", "app.bsky.actor.profile"),
            ("rkey", "self"),
        ],
    ) else {
        return Ok(Avatar::Unusable);
    };
    let r = match tokio::time::timeout_at(deadline, safe.get(&url)).await {
        Ok(Ok(r)) => r,
        _ => return Err(()),
    };
    match r.status {
        200 => {}
        // No profile record: a definite absence, not a failure.
        400 | 404 => return Ok(Avatar::None),
        _ => return Err(()),
    }
    // The image is named for the host the record was read from. A
    // redirect to another origin gives no image.
    if r.final_url.origin() != base.origin() {
        return Ok(Avatar::Unusable);
    }
    Ok(avatar_cid(&r.body).map_or(Avatar::None, Avatar::Cid))
}

/// The image URL of a card, or why there is none. The CID stored for the
/// account is used for [`AVATAR_FRESH`]; after that, or without one, the
/// profile record is read and its answer stored. `Err`: the fetch
/// failed. `Ok(None)`: the account has no avatar, or its endpoint is not
/// one an image may be named on.
async fn avatar(
    st: &WebState,
    cfg: &Config,
    did: &Did,
    endpoint: Option<&str>,
    deadline: tokio::time::Instant,
) -> Result<Option<String>, ()> {
    let stored = match st.api.pool.acquire().await {
        Ok(mut conn) => farsight_storage::handles::avatar_stored(&mut conn, did)
            .await
            .ok()
            .flatten(),
        Err(_) => None,
    };
    let fresh = stored.filter(|(_, at)| {
        (Utc::now() - *at)
            .to_std()
            .is_ok_and(|age| age < AVATAR_FRESH)
    });
    let cid = match fresh {
        Some((cid, _)) => Some(cid).filter(|c| !c.is_empty()),
        None => {
            let read = read_avatar(&st.safe, did, endpoint, deadline).await?;
            let found = match read {
                Avatar::Cid(c) => Some(c),
                Avatar::None => None,
                Avatar::Unusable => return Ok(None),
            };
            if let Ok(mut conn) = st.api.pool.acquire().await {
                let written =
                    farsight_storage::handles::avatar_store(&mut conn, did, found.as_deref()).await;
                if let Err(e) = written {
                    tracing::warn!(error = %e, "an avatar reference could not be stored");
                }
            }
            found
        }
    };
    Ok(cid.and_then(|c| avatar_url(cfg, did, endpoint, &c)))
}

/// The handle of a card: the cached answer, lodestar's verification if
/// the identity was read from it, or the account's claim verified
/// forward; cached like a page's. `Err`: the resolution did not finish
/// in time; nothing is cached.
async fn handle(
    st: &WebState,
    cfg: &Config,
    did: &Did,
    ident: &Identity,
    deadline: tokio::time::Instant,
) -> Result<Option<String>, ()> {
    if let Some(c) = handles::cached(st, cfg, did).await {
        m::handle_resolution(handles::Outcome::Cached);
        return Ok(match c {
            Cached::Handle(h) => Some(h),
            Cached::None => None,
        });
    }
    if let Some((outcome, found, at)) = ident.verified.clone() {
        m::handle_resolution(outcome);
        return Ok(handles::settle(st, cfg, did, found, at).await);
    }
    let claim = ident.claim.as_deref();
    // The account's identity was read: no claim means it names no
    // handle, and a claim that resolves to another account is not its
    // handle either. Both drop a handle shown until now.
    let (back, answered) = match claim {
        Some(c) => {
            let resolving = crate::pages::handle_to_did_answered(&st.safe, c);
            match tokio::time::timeout_at(deadline, resolving).await {
                Ok((back, answered)) => (Some(back), answered),
                Err(_) => {
                    m::handle_resolution(handles::Outcome::Failed);
                    return Err(());
                }
            }
        }
        None => (None, false),
    };
    let (outcome, found) = handles::classify(did, claim.map(str::to_owned), back, answered);
    m::handle_resolution(outcome);
    Ok(handles::settle(st, cfg, did, found, None).await)
}

/// A did:plc's identity from the lodestar instance. `Err`: it cannot
/// answer, and the audit log is read. `Ok(None)`: the DID is unknown or
/// tombstoned, as an audit log would say.
async fn identity_from_lodestar(
    safe: &SafeClient,
    cfg: &Config,
    did: &Did,
    deadline: tokio::time::Instant,
) -> Result<Option<Identity>, ()> {
    use farsight_core::lodestar::{Answer, Status};
    let lodestar_deadline = deadline.min(tokio::time::Instant::now() + handles::LODESTAR_WAIT);
    let answer =
        tokio::time::timeout_at(lodestar_deadline, handles::lodestar_account(safe, cfg, did))
            .await
            .unwrap_or(Answer::Unavailable);
    let found = match &answer {
        Answer::NotFound => Ok(None),
        Answer::Account(a) => match a.status {
            Status::Active => Ok(Some(Identity {
                created: a.created_at,
                claim: a.claimed_handle.clone(),
                pds: a.pds.clone(),
                verified: handles::from_lodestar(&answer),
            })),
            Status::Tombstoned => Ok(None),
            _ => Err(()),
        },
        Answer::Unavailable => Err(()),
    };
    m::lodestar_read(found.is_ok());
    found
}

async fn identity(
    safe: &SafeClient,
    cfg: &Config,
    did: &Did,
    deadline: tokio::time::Instant,
) -> Option<Identity> {
    if did.method() == DidMethod::Plc
        && farsight_core::lodestar::base(&cfg.backfill.lodestar_url).is_some()
        && let Ok(found) = identity_from_lodestar(safe, cfg, did, deadline).await
    {
        return found;
    }
    let url = match did.method() {
        DidMethod::Plc => Url::parse(&format!(
            "{}/{}/log/audit",
            cfg.backfill.plc_url.trim_end_matches('/'),
            did.as_str()
        ))
        .ok()?,
        DidMethod::Web => handles::document_url(cfg, did)?,
    };
    let r = tokio::time::timeout_at(deadline, safe.get(&url))
        .await
        .ok()?
        .ok()?;
    if r.status != 200 {
        return None;
    }
    match did.method() {
        DidMethod::Plc => read_audit_log(&r.body),
        DidMethod::Web => read_did_document(&r.body),
    }
}

/// Who a card is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum For {
    /// Anyone: `/card/{did}`.
    Public,
    /// A signed-in admin: `/admin/card/{did}`.
    Admin,
}

impl For {
    /// The cache class of an answer that would be `cache` on the public
    /// route: nothing made for an admin is ever stored.
    fn cache(self, cache: Cache) -> Cache {
        match self {
            For::Public => cache,
            For::Admin => Cache::Private,
        }
    }
}

fn plain(cfg: &Config, who: For, status: StatusCode, text: &'static str) -> Response {
    finish(
        (status, text).into_response(),
        cfg,
        who.cache(Cache::NoStore),
        false,
    )
}

fn fragment(cfg: &Config, who: For, view: &CardView, cache: Cache) -> Response {
    // A card is a fragment, not a page: never offered to search engines.
    super::page(view, StatusCode::OK, cfg, who.cache(cache), false)
}

/// The short card: the DID, the cached handle if any, and one line.
/// Nothing was fetched for it.
fn short_card(st: &WebState, did: &Did, created_unavailable: bool) -> CardView {
    CardView {
        did: did.to_string(),
        handle: st.public.handles.get(did.as_str()).map(|h| clean(&h)),
        avatar: None,
        placeholder: false,
        created_line: created_unavailable,
        created: None,
        created_words: "unavailable",
        note: Some("Profile not available right now."),
        pds_host: None,
    }
}

async fn card(
    st: &WebState,
    cfg: &Config,
    loaded: &Arc<farsight_core::config::LoadedConfig>,
    who: For,
    client: Option<ClientIp>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    // 1. The per-address class.
    let limit = Class::PublicCard.limit(cfg, None);
    if let Err((_, retry)) = st
        .api
        .limiter
        .check_ip(Class::PublicCard, client_addr(client), limit)
    {
        farsight_api::metrics::rate_limited(Class::PublicCard);
        m::card(Outcome::RateLimited);
        let mut r = plain(cfg, who, StatusCode::TOO_MANY_REQUESTS, "too many requests");
        r.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from(retry.max(1)));
        return r;
    }
    let Ok(did) = parse_did(path) else {
        return plain(cfg, who, StatusCode::BAD_REQUEST, "not a DID");
    };
    // 2. Is this account shown here? One lookup, in a query slot like
    // any query; no render slot. A visitor's lookup takes its slot as an
    // anonymous API call does, the operator's as a call with a token.
    let busy = || plain(cfg, who, StatusCode::SERVICE_UNAVAILABLE, "busy");
    let shown = {
        let _slots = match who {
            For::Public => match farsight_api::anonymous_query_slots(&st.api).await {
                Some((anon, query)) => (Some(anon), query),
                None => return busy(),
            },
            For::Admin => match crate::pages::permit(st).await {
                Ok(query) => (None, query),
                Err(_) => return busy(),
            },
        };
        // The operator's tables show withheld accounts and the operator
        // may look at them; an account this instance does not hold gets
        // nothing fetched for it on either route.
        let withheld = match who {
            For::Public => match st.public.withheld(&st.api.pool, loaded).await {
                Ok(w) => Some(w),
                Err(_) => return busy(),
            },
            For::Admin => None,
        };
        let Ok(mut conn) = st.api.pool.acquire().await else {
            return busy();
        };
        let found = match queries::actor(&mut conn, &did).await {
            Ok(Some(a)) => withheld
                .as_ref()
                .is_none_or(|w| w.reason(did.as_str(), Some(a.status)).is_none()),
            Ok(None) => false,
            Err(_) => return busy(),
        };
        // An account whose holder withheld its pages has no public card
        // either: read with the actor row, on the same connection, and a
        // failed read is `503`, never the card. The operator's card is
        // unchanged.
        let opted_out = match who {
            For::Public if found => {
                match farsight_storage::optouts::opted_out(&mut conn, &did).await {
                    Ok(b) => b,
                    Err(_) => return busy(),
                }
            }
            _ => false,
        };
        found && !opted_out
    };
    if !shown {
        // Unknown and withheld accounts answer alike.
        return plain(cfg, who, StatusCode::NOT_FOUND, "not found");
    }
    // 3. The process-wide budget.
    let budget = Class::PublicCardBudget.limit(cfg, None);
    if st
        .api
        .limiter
        .check(Class::PublicCardBudget, BUDGET_KEY, budget)
        .is_err()
    {
        m::card(Outcome::RateLimited);
        return fragment(cfg, who, &short_card(st, &did, false), Cache::NoStore);
    }
    // 4. The fetches, under one deadline.
    let deadline = tokio::time::Instant::now() + CARD_DEADLINE;
    let is_plc = did.method() == DidMethod::Plc;
    let Some(ident) = identity(&st.safe, cfg, &did, deadline).await else {
        if is_plc {
            m::card(Outcome::PlcTimeout);
            return fragment(cfg, who, &short_card(st, &did, true), Cache::NoStore);
        }
        // did:web has no creation time to lose; without its document the
        // card has the DID and whatever handle is cached.
        m::card(Outcome::PdsFailed);
        let mut view = short_card(st, &did, true);
        view.created_words = "unknown";
        return fragment(cfg, who, &view, Cache::NoStore);
    };
    let show_avatars = cfg.public_ui.show_avatars;
    let (handle, avatar) = tokio::join!(handle(st, cfg, &did, &ident, deadline), async {
        if show_avatars {
            avatar(st, cfg, &did, ident.pds.as_deref(), deadline).await
        } else {
            Ok(None)
        }
    });
    // 5. The fragment.
    let failed = handle.is_err() || avatar.is_err();
    let view = CardView {
        did: did.to_string(),
        handle: handle.ok().flatten().map(|h| clean(&h)),
        avatar: avatar.ok().flatten(),
        placeholder: show_avatars,
        created_line: true,
        created: ident.created.map(Stamp::of),
        created_words: "unknown",
        note: None,
        // The page's script names the list's image on this host, so it
        // is given only a host an image may be named on.
        pds_host: ident
            .pds
            .as_deref()
            .and_then(avatar_base)
            .and_then(|u| u.host_str().map(clean)),
    };
    if failed {
        m::card(Outcome::PdsFailed);
        return fragment(cfg, who, &view, Cache::NoStore);
    }
    m::card(if show_avatars {
        Outcome::Served
    } else {
        Outcome::AvatarsDisabled
    });
    fragment(cfg, who, &view, Cache::Public(FULL_CARD_MAX_AGE))
}

/// `GET /card/{did}`.
pub async fn route(
    State(st): State<Arc<WebState>>,
    headers: HeaderMap,
    client: Option<axum::Extension<ClientIp>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let started = Instant::now();
    let loaded = st.api.config.current();
    let resp = if loaded.config.access.public_ui {
        card(
            &st,
            &loaded.config,
            &loaded,
            For::Public,
            client.map(|c| c.0),
            path,
        )
        .await
    } else {
        // Own pages only: the signed-in account's own card, for its
        // page's header, and no other.
        let own = crate::selfview::signed_in(&st.public.selfview, &loaded.config, &headers);
        let asked = path.as_ref().ok().and_then(|p| Did::parse(&p.0).ok());
        if own.is_some() && own == asked {
            super::private(
                card(
                    &st,
                    &loaded.config,
                    &loaded,
                    For::Public,
                    client.map(|c| c.0),
                    path,
                )
                .await,
            )
        } else {
            crate::common::not_found()
        }
    };
    m::observe(Page::Card, resp.status(), started.elapsed());
    resp
}

/// `GET /admin/card/{did}`: the card for a signed-in admin. It does not go
/// through the admin pages' gate, whose answer to a navigation without a
/// session is a redirect to the sign-in page.
pub async fn admin_route(
    State(st): State<Arc<WebState>>,
    headers: HeaderMap,
    client: Option<axum::Extension<ClientIp>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let loaded = st.api.config.current();
    if loaded.admin_auth() == AdminAuth::Disabled
        || crate::pages::admin(&st, &headers).await.is_none()
    {
        return crate::common::not_found();
    }
    card(
        &st,
        &loaded.config,
        &loaded,
        For::Admin,
        client.map(|c| c.0),
        path,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn log(entries: Value) -> Vec<u8> {
        serde_json::to_vec(&entries).unwrap()
    }

    #[test]
    fn audit_log_gives_creation_claim_and_pds() {
        let body = log(json!([
            {"createdAt": "2023-04-12T04:53:57.057Z", "nullified": false, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://old.example"],
                "services": {"atproto_pds": {"type": "AtprotoPersonalDataServer", "endpoint": "https://old.example"}}}},
            {"createdAt": "2024-01-01T00:00:00.000Z", "nullified": false, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://Alice.Example"],
                "services": {"atproto_pds": {"endpoint": "https://pds.example"}}}},
            {"createdAt": "2024-02-01T00:00:00.000Z", "nullified": true, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://mallory.example"],
                "services": {"atproto_pds": {"endpoint": "https://evil.example"}}}}
        ]));
        let i = read_audit_log(&body).unwrap();
        assert_eq!(
            i.created.unwrap().to_rfc3339(),
            "2023-04-12T04:53:57.057+00:00"
        );
        // The last operation that is not nullified.
        assert_eq!(i.claim.as_deref(), Some("alice.example"));
        assert_eq!(i.pds.as_deref(), Some("https://pds.example"));
    }

    #[test]
    fn legacy_create_and_tombstone() {
        let body = log(json!([
            {"createdAt": "2022-11-17T00:35:16.391Z", "nullified": false, "operation": {
                "type": "create", "handle": "Bob.Example", "service": "https://pds.example",
                "signingKey": "did:key:x", "recoveryKey": "did:key:y", "prev": null}}
        ]));
        let i = read_audit_log(&body).unwrap();
        assert_eq!(i.claim.as_deref(), Some("bob.example"));
        assert_eq!(i.pds.as_deref(), Some("https://pds.example"));
        let dead = log(json!([
            {"createdAt": "2022-11-17T00:35:16.391Z", "nullified": false, "operation": {
                "type": "create", "handle": "bob.example", "service": "https://pds.example"}},
            {"createdAt": "2023-01-01T00:00:00.000Z", "nullified": false, "operation": {
                "type": "plc_tombstone", "prev": "bafy"}}
        ]));
        assert_eq!(read_audit_log(&dead), None);
        assert_eq!(read_audit_log(b"[]"), None);
        assert_eq!(
            read_audit_log(b"{\"message\":\"DID not registered\"}"),
            None
        );
        assert_eq!(read_audit_log(b"<html>"), None);
        // A handle that is not a hostname is no claim.
        let odd = log(json!([
            {"createdAt": "2022-11-17T00:35:16.391Z", "operation": {
                "type": "create", "handle": "<script>", "service": "https://pds.example"}}
        ]));
        assert_eq!(read_audit_log(&odd).unwrap().claim, None);
    }

    #[test]
    fn did_web_document() {
        let doc = serde_json::to_vec(&json!({
            "id": "did:web:alice.example",
            "alsoKnownAs": ["at://alice.example"],
            "service": [
                {"id": "#other", "serviceEndpoint": "https://x.example"},
                {"id": "did:web:alice.example#atproto_pds", "serviceEndpoint": "https://pds.example"}
            ]
        }))
        .unwrap();
        let i = read_did_document(&doc).unwrap();
        assert_eq!(i.created, None);
        assert_eq!(i.claim.as_deref(), Some("alice.example"));
        assert_eq!(i.pds.as_deref(), Some("https://pds.example"));
    }

    #[test]
    fn the_log_read_as_a_history() {
        let log = json!([
            {"createdAt": "2023-01-01T00:00:00Z", "nullified": false, "operation": {
                "type": "create", "handle": "First.Example", "service": "https://old.example"}},
            // The same handle and host again: no change.
            {"createdAt": "2023-02-01T00:00:00Z", "nullified": false, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://first.example"],
                "services": {"atproto_pds": {"endpoint": "https://old.example"}}}},
            {"createdAt": "2023-03-01T00:00:00Z", "nullified": false, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://second.example"],
                "services": {"atproto_pds": {"endpoint": "https://old.example"}}}},
            // Nullified: it never took effect.
            {"createdAt": "2023-04-01T00:00:00Z", "nullified": true, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://evil.example"],
                "services": {"atproto_pds": {"endpoint": "https://evil.example"}}}},
            {"createdAt": "2023-05-01T00:00:00Z", "nullified": false, "operation": {
                "type": "plc_operation", "alsoKnownAs": ["at://first.example"],
                "services": {"atproto_pds": {"endpoint": "https://new.example:8443"}}}}
        ]);
        let h = read_history(log.to_string().as_bytes()).unwrap();
        let names = |v: &[Held]| v.iter().map(|x| x.value.clone()).collect::<Vec<_>>();
        // A handle taken again is listed again; oldest first.
        assert_eq!(
            names(&h.handles),
            ["first.example", "second.example", "first.example"]
        );
        assert_eq!(names(&h.hosts), ["old.example", "new.example"]);
        assert_eq!(h.handles[1].since.to_rfc3339(), "2023-03-01T00:00:00+00:00");
        // A log with nothing to list, and one that is not a log.
        let empty = json!([{"createdAt": "2023-01-01T00:00:00Z", "operation": {
            "type": "plc_operation", "alsoKnownAs": [], "services": {}}}]);
        assert_eq!(
            read_history(empty.to_string().as_bytes()),
            Some(LogHistory::default())
        );
        assert_eq!(read_history(b"{}"), None);
    }

    #[test]
    fn lodestars_history_reads_like_the_log() {
        use farsight_core::lodestar::Change;
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        let c = |t: &str, h: Option<&str>, p: &str| Change {
            changed_at: at(t),
            handle_claim: h.map(str::to_owned),
            pds: Some(p.to_owned()),
        };
        // Newest first, as lodestar gives them.
        let changes = [
            c(
                "2023-05-01T00:00:00Z",
                Some("first.example"),
                "https://new.example:8443",
            ),
            c(
                "2023-03-01T00:00:00Z",
                Some("second.example"),
                "https://old.example",
            ),
            c("2023-02-01T00:00:00Z", None, "https://old.example"),
            c(
                "2023-01-01T00:00:00Z",
                Some("first.example"),
                "https://old.example",
            ),
        ];
        let h = lodestar_history(&changes);
        let names = |v: &[Held]| v.iter().map(|x| x.value.clone()).collect::<Vec<_>>();
        assert_eq!(
            names(&h.handles),
            ["first.example", "second.example", "first.example"]
        );
        assert_eq!(names(&h.hosts), ["old.example", "new.example"]);
        assert_eq!(h.handles[1].since, at("2023-03-01T00:00:00Z"));
        assert_eq!(h.hosts[1].since, at("2023-05-01T00:00:00Z"));
        assert_eq!(lodestar_history(&[]), LogHistory::default());
    }

    #[test]
    fn only_a_plain_https_endpoint_may_carry_the_image() {
        assert!(avatar_base("https://pds.example").is_some());
        assert!(avatar_base("https://pds.example:8443/").is_some());
        for bad in [
            "http://pds.example",
            "https://user:pw@pds.example",
            "https://user@pds.example",
            "https://pds.example/?x=1",
            "https://pds.example/#frag",
            "ftp://pds.example",
            "pds.example",
            "",
        ] {
            assert!(avatar_base(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn an_image_is_never_named_on_a_private_host() {
        for bad in [
            "https://192.168.1.1",
            "https://10.0.0.5:8443",
            "https://[fd00::1]",
            "https://127.0.0.1",
            "https://localhost",
            "https://printer",
            "https://nas.local",
            "https://pds.internal",
            "https://router.LAN",
            "https://1.168.192.in-addr.arpa",
        ] {
            assert!(avatar_base(bad).is_none(), "{bad}");
        }
        assert!(public_host("pds.example"));
        assert!(public_host("Shiitake.us-east.host.bsky.network"));
        assert!(!public_host("203.0.113.7"));
        assert!(!public_host(""));
    }

    #[test]
    fn cids_and_image_urls() {
        let cid = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku";
        assert!(is_cid(cid));
        for bad in [
            "",
            "b",
            "Qmabcdefghijklmnopqrstuvwxyz",
            "bafkrei\"><script>",
            "bafkrei/../x",
            "BAFKREIHDWDCEFGH4DQ",
        ] {
            assert!(!is_cid(bad), "{bad}");
        }
        assert!(!is_cid(&format!("b{}", "a".repeat(MAX_CID))));
        let body = serde_json::to_vec(&json!({"uri": "at://x", "value": {
            "avatar": {"$type": "blob", "ref": {"$link": cid}, "mimeType": "image/jpeg", "size": 1}
        }}))
        .unwrap();
        assert_eq!(avatar_cid(&body).as_deref(), Some(cid));
        let none = serde_json::to_vec(&json!({"value": {"displayName": "x"}})).unwrap();
        assert_eq!(avatar_cid(&none), None);
        let did = Did::parse("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        assert_eq!(
            thumbnail_url(&did, cid).as_deref(),
            Some(
                format!("https://cdn.bsky.app/img/avatar_thumbnail/plain/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/{cid}@jpeg")
                    .as_str()
            )
        );
        assert_eq!(thumbnail_url(&did, "x/../y"), None);
        // By default no image is named on an account's own server.
        let mut cfg = Config::default();
        assert!(
            avatar_url(&cfg, &did, Some("https://pds.example"), cid)
                .is_some_and(|u| u.starts_with(THUMBNAILS))
        );
        cfg.public_ui.avatar_thumbnails = false;
        assert!(
            avatar_url(&cfg, &did, Some("https://pds.example"), cid).is_some_and(
                |u| u.starts_with("https://pds.example/xrpc/com.atproto.sync.getBlob?")
            )
        );
        assert_eq!(
            avatar_url(&cfg, &did, Some("http://pds.example"), cid),
            None
        );
        cfg.public_ui.avatar_thumbnails = true;
        assert!(avatar_url(&cfg, &did, None, cid).is_some_and(|u| u.starts_with(THUMBNAILS)));
        let odd =
            serde_json::to_vec(&json!({"value": {"avatar": {"ref": {"$link": "x y"}}}})).unwrap();
        assert_eq!(avatar_cid(&odd), None);
        let base = avatar_base("https://pds.example/").unwrap();
        assert_eq!(
            xrpc(
                &base,
                "com.atproto.sync.getBlob",
                &[("did", "did:web:a.example%3A8080"), ("cid", cid)]
            )
            .unwrap()
            .as_str(),
            format!(
                "https://pds.example/xrpc/com.atproto.sync.getBlob?did=did%3Aweb%3Aa.example%253A8080&cid={cid}"
            )
        );
    }

    #[test]
    fn nothing_made_for_an_admin_is_stored() {
        for c in [Cache::Public(FULL_CARD_MAX_AGE), Cache::NoStore] {
            assert_eq!(For::Admin.cache(c), Cache::Private);
            assert_eq!(For::Public.cache(c), c);
        }
        let cfg = Config::default();
        let r = plain(&cfg, For::Admin, StatusCode::NOT_FOUND, "not found");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store, private");
        let r = plain(&cfg, For::Public, StatusCode::NOT_FOUND, "not found");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    }

    #[test]
    fn outcome_labels_are_the_documented_set() {
        let labels: Vec<&str> = Outcome::ALL.iter().map(|o| o.label()).collect();
        assert_eq!(
            labels,
            [
                "served",
                "rate_limited",
                "plc_timeout",
                "pds_failed",
                "avatars_disabled"
            ]
        );
    }
}
