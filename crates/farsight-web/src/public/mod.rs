//! The public UI (see `docs/design/web-ui.md`): `/`, `/search`,
//! `/did/…`, `/list/…`, `/card/…`, and `/robots.txt`.
//!
//! Anyone may look up the block relationships of a DID or a list. The
//! surface is toggled by `access.public_ui` and shaped by `[public_ui]`,
//! both read per request.
//!
//! Rules every handler here keeps:
//!
//! - **Off means absent.** With the toggle off, a public route answers
//!   like any unknown route. (`/` is shared: it then leads to the admin
//!   UI, or is a few lines of text.) The one exception is own pages only
//!   ([`crate::selfview`]), which is what an instance with the admin UI
//!   on and a hostname that is a domain name gets with the toggle off:
//!   `/` is the account
//!   holders' sign-in, and a signed-in holder may open their own
//!   account's page, the pages of the lists they own and their own card.
//!   Every other account on those pages is quiet and every other list is
//!   plain text, so nothing there leads anywhere else.
//! - **No way out.** A public page links only to public pages, to the
//!   record viewer when the operator configures one, and to the account
//!   holders' own sign-in at `/account` ([`crate::privacy`]). It names no
//!   admin route. Removed records are an admin page ([`crate::history`]).
//! - **Responses do not depend on the caller.** A response is a function
//!   of the path, the query string and the instance's state: no cookie is
//!   read or set, and no request header changes the body. That is what
//!   makes `Cache-Control: public` safe (see `docs/design/security.md`).
//!   The `/account*` responses are the exception: they read and set
//!   cookies, and are `no-store, private`. So is every page served in
//!   own-pages-only mode, which exists only for a session.
//! - **One withheld rule, two tiers.** An account that is hidden (see
//!   `docs/design/storage.md`) or in `public_ui.excluded_dids` has no
//!   page, appears in no row and has no card. An account whose holder
//!   opted out (`public_optouts`) has no page and no card, and its rows
//!   stay, quieted: its name is plain text, with no link, no avatar and
//!   no card. The notice is the same for every reason.
//! - **No writes.** A public page view never interns a row, never
//!   enqueues backfill work and never writes. (A row shown as a bare DID
//!   asks the in-memory warming worker for that account's handle; nothing
//!   is stored.) `POST /account/set` writes one `public_optouts` row, or
//!   removes it, and nothing else.
//! - **No inline script.** Everything the pages run is the static script
//!   and the vendored htmx; the CSP allows nothing else.

pub mod card;
pub mod coverage;
pub mod handles;
pub mod metrics;
pub mod pages;
pub mod paging;
pub mod pass;
pub mod search;
pub mod sync;
pub mod text;
pub mod top;
pub mod warming;

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use askama::Template;
use axum::Router;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use farsight_api::clientip::ClientIp;
use farsight_api::params::Params;
use farsight_api::ratelimit::Class;
use farsight_core::config::{AdminAuth, Config, LoadedConfig};
use farsight_core::{Did, RecordKey};
use farsight_storage::codes::ActorStatus;
use farsight_storage::handles::HandleCache;
use tokio::sync::Notify;

use self::metrics::Page;
use crate::pages::WebState;
use farsight_storage::ids::ActorId;
use farsight_storage::ui_rows::Find;

/// Rows per page of every public table. There is no `limit` parameter.
pub const PAGE_ROWS: i64 = 50;
/// A section's count is exact up to here. The bound is far above any
/// section an instance holds today; it only keeps a runaway count from
/// running to the query timeout. Beyond it: "more than 5,000,000", and
/// page controls without a last page.
pub const COUNT_CAP: i64 = 5_000_000;
/// How long a section's count answers the views that follow the one
/// that read it: as long as a cache in front of Farsight keeps the page.
pub const COUNT_MEMO: Duration = Duration::from_secs(30);
/// Counts remembered at once.
pub const COUNT_MEMO_MAX: usize = 4096;
/// Longest a page waits for a render slot before `503`.
pub const RENDER_WAIT: Duration = Duration::from_secs(2);
/// How long the ids of `public_ui.excluded_dids` are reused before they
/// are read again (an excluded DID may be interned later).
pub const EXCLUDED_REFRESH: Duration = Duration::from_secs(30);
/// Longest `{did}` path segment, in bytes.
pub const MAX_DID_SEGMENT: usize = 512;

/// `Content-Security-Policy` of every public page: no inline script or
/// style, nothing from another origin, no framing.
pub const CSP: &str = "default-src 'none'; style-src 'self'; script-src 'self'; \
                       img-src 'self'; connect-src 'self'; base-uri 'none'; \
                       form-action 'self'; frame-ancestors 'none'";
/// The same with images from any `https` origin: profile cards show an
/// avatar that the visitor's browser fetches from the account's own
/// server. In force while `public_ui.show_avatars` is on.
pub const CSP_AVATARS: &str = "default-src 'none'; style-src 'self'; script-src 'self'; \
                               img-src 'self' https:; connect-src 'self'; base-uri 'none'; \
                               form-action 'self'; frame-ancestors 'none'";

/// The policy in force for `cfg`.
pub fn csp(cfg: &Config) -> &'static str {
    if cfg.public_ui.show_avatars {
        CSP_AVATARS
    } else {
        CSP
    }
}

/// The stylesheet of the public pages, served at `/static/public.css`.
pub const PUBLIC_CSS: &str = include_str!("../../static/public.css");
/// The script: theme toggle, local times, profile cards.
pub const PUBLIC_JS: &str = include_str!("../../static/public.js");
/// The admin pages' script: its own copy, changed separately.
pub const ADMIN_JS: &str = include_str!("../../static/admin.js");
/// The one preview image, the same for every page (1200×630).
pub const OG_IMAGE: &[u8] = include_bytes!("../../static/og-default.png");
/// The icon of every page's browser tab: Farsight's mark.
pub const FAVICON: &str = include_str!("../../static/favicon.svg");
pub use crate::common::OG_IMAGE_PATH;

// ---------------------------------------------------------------------------
// State

/// Bound on concurrent public page renders (`public_ui.query_concurrency`,
/// read per request, so the bound is hot).
#[derive(Debug, Default)]
pub struct RenderGate {
    active: Mutex<usize>,
    freed: Notify,
}

/// A held render slot. Dropping it frees the slot and wakes a waiting
/// render.
#[derive(Debug)]
pub struct RenderSlot<'a> {
    gate: &'a RenderGate,
}

/// What a page holds while it renders: its render slot and its address's
/// place among the renders under way. Dropping it frees both.
#[derive(Debug)]
pub struct Rendering<'a> {
    _slot: RenderSlot<'a>,
    _flight: farsight_api::ratelimit::Flight,
    /// The page's slot among those open to anonymous callers.
    _anon: tokio::sync::OwnedSemaphorePermit,
}

/// What a remembered count is of.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Which {
    /// A section (`Counted` as a number), its key, and whether
    /// taken-down accounts count.
    Section(u8, i64, bool),
    /// The lists naming an account.
    NamingLists(i64),
    /// The listblock records on the lists naming an account.
    NamingListblocks(i64),
}

/// A remembered count's key: what was counted, under which exclusion
/// list, with which filter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CountKey {
    which: Which,
    /// The exclusion list's identity: a refreshed list is another key.
    excluded: usize,
    find: Option<(Vec<i64>, Option<String>)>,
}

impl CountKey {
    /// The key of a count of `which` under `w`, filtered by `find`.
    pub fn new(which: Which, w: &Withheld, find: Option<&Find>) -> CountKey {
        CountKey {
            which,
            excluded: Arc::as_ptr(&w.ids) as usize,
            find: find.map(|f| (f.ids.iter().map(|i| i.get()).collect(), f.pattern.clone())),
        }
    }
}

/// Section counts read in the last [`COUNT_MEMO`]. Counting a section
/// scans its index, which for a large account is the most expensive
/// thing a page does; a page that is viewed often, or asked for under
/// many addresses, counts once in that time.
#[derive(Debug)]
pub struct CountMemo {
    counts: Mutex<HashMap<CountKey, (Instant, i64)>>,
    ttl: Duration,
}

impl Default for CountMemo {
    fn default() -> Self {
        CountMemo::new(count_memo_ttl())
    }
}

#[cfg(feature = "harness")]
fn count_memo_ttl() -> Duration {
    // Harness only: a harness that changes rows between two views of a
    // page sets 0 to read every count afresh.
    std::env::var("FARSIGHT_HARNESS_COUNT_MEMO_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map_or(COUNT_MEMO, Duration::from_secs)
}

#[cfg(not(feature = "harness"))]
fn count_memo_ttl() -> Duration {
    COUNT_MEMO
}

impl CountMemo {
    /// A memo that keeps a count for `ttl`.
    pub fn new(ttl: Duration) -> CountMemo {
        CountMemo {
            counts: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    /// The count under `key`, if it was read within the lifetime.
    pub fn get(&self, key: &CountKey) -> Option<i64> {
        self.get_at(key, Instant::now())
    }

    fn get_at(&self, key: &CountKey, now: Instant) -> Option<i64> {
        let m = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        m.get(key)
            .filter(|(at, _)| now.saturating_duration_since(*at) < self.ttl)
            .map(|(_, n)| *n)
    }

    /// Remembers a count just read.
    pub fn put(&self, key: CountKey, n: i64) {
        self.put_at(key, n, Instant::now());
    }

    fn put_at(&self, key: CountKey, n: i64, now: Instant) {
        if self.ttl.is_zero() {
            return;
        }
        let mut m = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if m.len() >= COUNT_MEMO_MAX && !m.contains_key(&key) {
            m.retain(|_, (at, _)| now.saturating_duration_since(*at) < self.ttl);
            // Still full of live counts: start over rather than grow.
            if m.len() >= COUNT_MEMO_MAX {
                m.clear();
            }
        }
        m.insert(key, (now, n));
    }

    /// Counts held now, expired ones not yet dropped included.
    pub fn len(&self) -> usize {
        self.counts.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Whether no count is held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Renders one address (IPv6: one /48) may have under way: half of the
/// render slots, at least one. The rest stay free for other visitors.
pub fn renders_per_address(slots: usize) -> usize {
    (slots / 2).max(1)
}

impl Drop for RenderSlot<'_> {
    fn drop(&mut self) {
        let mut a = self.gate.active.lock().unwrap_or_else(|e| e.into_inner());
        *a = a.saturating_sub(1);
        drop(a);
        self.gate.freed.notify_one();
    }
}

impl RenderGate {
    fn try_take(&self, limit: usize) -> Option<RenderSlot<'_>> {
        let mut a = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if *a < limit.max(1) {
            *a += 1;
            Some(RenderSlot { gate: self })
        } else {
            None
        }
    }

    /// Takes a slot, waiting at most `wait` while `limit` are held.
    pub async fn acquire(&self, limit: usize, wait: Duration) -> Option<RenderSlot<'_>> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            // Register before checking, so a slot freed in between wakes us.
            freed.as_mut().enable();
            if let Some(s) = self.try_take(limit) {
                return Some(s);
            }
            if tokio::time::timeout_at(deadline, freed).await.is_err() {
                return None;
            }
        }
    }

    /// Slots held now.
    pub fn active(&self) -> usize {
        *self.active.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Why an account is withheld (`farsight_public_ui_withheld_total`). The
/// pages never show which.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WithheldReason {
    /// A hidden account status.
    HiddenStatus,
    /// In `public_ui.excluded_dids`.
    OperatorExcluded,
    /// The account's holder asked for its pages to be withheld
    /// (`public_optouts`). Never answered by [`Withheld::reason`]: that
    /// rule also drops rows, and an opted-out account's rows stay. The
    /// page handlers and the card read it themselves.
    SelfOptOut,
    /// A list's page, the list being marked taken down (the configured
    /// AppView no longer serves it). Lists only; the list page reads it
    /// itself.
    ListTakenDown,
}

impl WithheldReason {
    /// Every reason.
    pub const ALL: [WithheldReason; 4] = [
        WithheldReason::HiddenStatus,
        WithheldReason::OperatorExcluded,
        WithheldReason::SelfOptOut,
        WithheldReason::ListTakenDown,
    ];

    /// The `reason` label of `farsight_public_ui_withheld_total`.
    pub fn label(self) -> &'static str {
        match self {
            WithheldReason::HiddenStatus => "hidden_status",
            WithheldReason::OperatorExcluded => "operator_excluded",
            WithheldReason::SelfOptOut => "self_opt_out",
            WithheldReason::ListTakenDown => "list_taken_down",
        }
    }
}

/// The operator's exclusion list, as the pages use it.
#[derive(Debug, Clone, Default)]
pub struct Withheld {
    /// The excluded DIDs (exact, from config).
    pub dids: Arc<HashSet<String>>,
    /// `actors.id` of the excluded DIDs that are interned (SQL filters and
    /// counts; refreshed every [`EXCLUDED_REFRESH`]).
    pub ids: Arc<Vec<ActorId>>,
}

impl Withheld {
    /// Whether the operator excludes `did`.
    pub fn excluded(&self, did: &str) -> bool {
        self.dids.contains(did)
    }

    /// Why `did` with stored `status` (`None`: no `actors` row) is
    /// withheld, if it is.
    pub fn reason(&self, did: &str, status: Option<ActorStatus>) -> Option<WithheldReason> {
        if self.excluded(did) {
            Some(WithheldReason::OperatorExcluded)
        } else if status.is_some_and(ActorStatus::is_hidden) {
            Some(WithheldReason::HiddenStatus)
        } else {
            None
        }
    }
}

#[derive(Debug)]
struct ExcludedCache {
    // Held so the allocation cannot be reused for another config while
    // this entry is compared by pointer.
    config: Arc<LoadedConfig>,
    at: Instant,
    withheld: Withheld,
}

/// A change waiting for the operator's confirmation.
#[derive(Debug, Clone)]
pub struct PendingEnable {
    /// When the confirmation page was rendered.
    pub at: Instant,
    /// CSRF token of the admin session that asked.
    pub csrf: String,
    /// What to write once confirmed.
    pub change: crate::public_settings::Change,
}

/// State of the public UI, in memory. Kept whether or not the public UI
/// is on, since the admin pages use the handle cache too.
#[derive(Debug, Default)]
pub struct PublicState {
    /// Verified handles: the memory layer in front of `handle_cache`.
    pub handles: HandleCache,
    /// Accounts whose handles the warming worker is asked to verify.
    pub warm: warming::WarmQueue,
    /// How many public pages are being rendered now, bounded per request
    /// by `public_ui.query_concurrency`.
    pub render: RenderGate,
    excluded: Mutex<Option<ExcludedCache>>,
    /// Enable requests awaiting confirmation, by confirmation token.
    pub pending: Mutex<HashMap<String, PendingEnable>>,
    /// How far the handle pass has got.
    pub progress: pass::Progress,
    /// Section counts read in the last half minute.
    pub counts: CountMemo,
    /// Page renders under way per client address.
    pub rendering: farsight_api::ratelimit::InFlight,
    /// The account holders' sign-in: its flows, change grants and the
    /// dashboard's count.
    pub privacy: crate::privacy::PrivacyState,
    /// Own-pages-only sessions ([`crate::selfview`]).
    pub selfview: crate::selfview::Sessions,
}

impl PublicState {
    /// The exclusion list for the config in force.
    pub async fn withheld(
        &self,
        pool: &sqlx::PgPool,
        cfg: &Arc<LoadedConfig>,
    ) -> Result<Withheld, sqlx::Error> {
        {
            let g = self.excluded.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = g.as_ref()
                && Arc::ptr_eq(&c.config, cfg)
                && c.at.elapsed() < EXCLUDED_REFRESH
            {
                return Ok(c.withheld.clone());
            }
        }
        // In canonical form, as the stored DIDs they are compared with
        // are: a hand-edited list may spell a did:web host in another
        // case.
        let list: Vec<String> = cfg
            .config
            .public_ui
            .excluded_dids
            .iter()
            .map(|d| Did::parse(d).map_or_else(|_| d.clone(), Did::into_string))
            .collect();
        let ids = if list.is_empty() {
            Vec::new()
        } else {
            let mut conn = pool.acquire().await?;
            farsight_storage::public::actor_ids(&mut conn, &list)
                .await
                .map_err(|e| match e {
                    farsight_storage::StorageError::Db(e) => e,
                    other => sqlx::Error::Protocol(other.to_string()),
                })?
        };
        let withheld = Withheld {
            dids: Arc::new(list.into_iter().collect()),
            ids: Arc::new(ids),
        };
        *self.excluded.lock().unwrap_or_else(|e| e.into_inner()) = Some(ExcludedCache {
            config: cfg.clone(),
            at: Instant::now(),
            withheld: withheld.clone(),
        });
        Ok(withheld)
    }
}

// ---------------------------------------------------------------------------
// Layout

/// The OpenGraph and Twitter tags of a page. They carry no data: platforms
/// keep previews for days, and a count in a preview is a stale claim with
/// no date and no coverage.
#[derive(Debug, Clone, Template)]
#[template(path = "_opengraph.html")]
pub struct OpenGraph {
    /// `og:title`.
    pub title: String,
    /// `og:description`.
    pub description: &'static str,
    /// `og:url`: `https://{server.hostname}{path}`, never from a header.
    pub url: String,
    /// `og:site_name`.
    pub site: String,
    /// `og:image`, unless `show_opengraph_image` is off.
    pub image: Option<String>,
}

/// Fixed preview text of an account page.
pub const OG_ACCOUNT: &str = "Block records for this account as indexed by this Farsight \
                              instance. Open the page for current data.";
/// Fixed preview text of a list page.
pub const OG_LIST: &str = "Block records for this list as indexed by this Farsight instance. \
                           Open the page for current data.";
/// Fixed preview text of the other pages.
pub const OG_INSTANCE: &str = "An independent index of public block records on the AT Protocol \
                               network. Open the page for current data.";

/// What the shared layout needs.
#[derive(Debug, Clone)]
pub struct Chrome {
    /// `public_ui.dark_mode_default`: `light`, `dark` or `system`.
    pub theme: &'static str,
    /// The page's OpenGraph and Twitter tags, printed in its `<head>`.
    pub og: OpenGraph,
    /// The home page: its bar has no search form and no guide button,
    /// because the page itself has both.
    pub home: bool,
    /// The bar carries the plain "Sign in" link to `/account`
    /// ([`crate::privacy::optout_live`]). A function of the config alone:
    /// the bar is the same for every visitor.
    pub sign_in: bool,
    /// Own pages only ([`crate::selfview::live`]): the bar has no search
    /// form.
    pub self_view: bool,
    /// A page made for a signed-in account holder (own pages only): the
    /// bar has the "Sign out" button.
    pub signed_in: bool,
}

/// Builds the layout data of a page at `path` (no query string).
pub fn chrome(cfg: &Config, og_title: &str, og_text: &'static str, path: &str) -> Chrome {
    let host = &cfg.server.hostname;
    Chrome {
        sign_in: crate::privacy::optout_live(cfg),
        self_view: crate::selfview::live(cfg),
        signed_in: false,
        theme: cfg.public_ui.dark_mode_default.as_str(),
        og: OpenGraph {
            title: og_title.to_owned(),
            description: og_text,
            url: format!("https://{host}{path}"),
            site: format!("Farsight at {host}"),
            image: cfg
                .public_ui
                .show_opengraph_image
                .then(|| format!("https://{host}{OG_IMAGE_PATH}")),
        },
        home: false,
    }
}

// ---------------------------------------------------------------------------
// Responses

/// How a response may be cached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cache {
    /// `public, max-age=<s>`.
    Public(u32),
    /// `no-store`.
    NoStore,
    /// `no-store, private`: an answer made for a signed-in admin.
    Private,
}

/// A response that is not the page asked for.
#[derive(Debug)]
pub enum Fail {
    /// The route does not exist for this configuration.
    Absent,
    /// Rate limited; `Retry-After` seconds.
    Limited(u64),
    /// Unparseable path or query.
    Bad {
        /// What was wrong.
        message: String,
        /// A way forward: (href, text).
        link: Option<(String, String)>,
    },
    /// Nothing is known under this address.
    NotFound {
        /// The 404 page's heading.
        title: String,
        /// What the page says under it.
        message: String,
        /// A way forward: (href, text). `None` links back to search.
        link: Option<(String, String)>,
    },
    /// Render queue full or a query timed out.
    Busy,
    /// Anything else; details are logged.
    Internal,
    /// A failure page the handler rendered itself.
    Rendered(Box<Response>),
}

impl From<sqlx::Error> for Fail {
    fn from(e: sqlx::Error) -> Fail {
        Fail::from(farsight_api::error::XrpcError::from(e))
    }
}

impl From<farsight_storage::StorageError> for Fail {
    fn from(e: farsight_storage::StorageError) -> Fail {
        Fail::from(farsight_api::error::XrpcError::from(e))
    }
}

impl From<farsight_api::error::XrpcError> for Fail {
    fn from(e: farsight_api::error::XrpcError) -> Fail {
        match e.status {
            StatusCode::SERVICE_UNAVAILABLE => Fail::Busy,
            _ => Fail::Internal,
        }
    }
}

/// A plain message page.
#[derive(Template)]
#[template(path = "public_message.html")]
struct MessagePage {
    c: Chrome,
    title: String,
    message: String,
    link: Option<(String, String)>,
}

fn robots_tag(h: &mut axum::http::HeaderMap, cfg: &Config, indexable: bool) {
    if !(indexable && cfg.public_ui.crawlable) {
        h.insert(
            "x-robots-tag",
            HeaderValue::from_static("noindex, nofollow"),
        );
    }
}

/// Finishes a public response: cache class, robots tag and the fixed
/// security headers.
pub fn finish(mut r: Response, cfg: &Config, cache: Cache, indexable: bool) -> Response {
    let h = r.headers_mut();
    let cc = match cache {
        Cache::Public(age) => format!("public, max-age={age}"),
        Cache::NoStore => "no-store".to_owned(),
        Cache::Private => crate::common::NO_STORE.to_owned(),
    };
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_str(&cc).expect("ascii"),
    );
    robots_tag(h, cfg, indexable);
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(csp(cfg)),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    r
}

/// Renders a page template with `status`.
pub fn page<T: Template>(
    t: &T,
    status: StatusCode,
    cfg: &Config,
    cache: Cache,
    indexable: bool,
) -> Response {
    let mut r = crate::common::render(t);
    if r.status() == StatusCode::OK {
        *r.status_mut() = status;
        finish(r, cfg, cache, indexable)
    } else {
        // The template failed to render: an error, never cached.
        finish(r, cfg, Cache::NoStore, false)
    }
}

fn message_page(
    cfg: &Config,
    status: StatusCode,
    title: &str,
    message: &str,
    link: Option<(String, String)>,
) -> Response {
    let t = MessagePage {
        c: chrome(
            cfg,
            &format!("Farsight at {}", cfg.server.hostname),
            OG_INSTANCE,
            "/",
        ),
        title: title.to_owned(),
        message: message.to_owned(),
        link,
    };
    // Every 4xx and 5xx is `no-store` and never offered to search engines.
    page(&t, status, cfg, Cache::NoStore, false)
}

/// The response for a [`Fail`].
pub fn fail(cfg: &Config, f: Fail) -> Response {
    let home = || Some(("/".to_owned(), "Back to search".to_owned()));
    match f {
        Fail::Absent => crate::common::not_found(),
        Fail::Limited(retry) => {
            let mut r = message_page(
                cfg,
                StatusCode::TOO_MANY_REQUESTS,
                "Too many requests",
                "Too many requests from your address. Wait a few seconds and try again.",
                None,
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(retry.max(1)));
            r
        }
        Fail::Bad { message, link } => message_page(
            cfg,
            StatusCode::BAD_REQUEST,
            "That address cannot be read",
            &message,
            link.or_else(home),
        ),
        Fail::NotFound {
            title,
            message,
            link,
        } => message_page(
            cfg,
            StatusCode::NOT_FOUND,
            &title,
            &message,
            link.or_else(home),
        ),
        Fail::Busy => {
            let mut r = message_page(
                cfg,
                StatusCode::SERVICE_UNAVAILABLE,
                "Busy",
                "This instance is busy. Try again in a moment.",
                None,
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(1u64));
            r
        }
        Fail::Internal => message_page(
            cfg,
            StatusCode::INTERNAL_SERVER_ERROR,
            "Something went wrong",
            "Something went wrong. The details were logged for the operator.",
            None,
        ),
        Fail::Rendered(r) => *r,
    }
}

/// A relative redirect to a public page, `no-store`.
pub fn redirect(cfg: &Config, to: &str) -> Response {
    debug_assert!(to.starts_with('/') && !to.starts_with("//"));
    let r = (
        StatusCode::SEE_OTHER,
        [(
            header::LOCATION,
            HeaderValue::from_str(to).expect("ascii path"),
        )],
    )
        .into_response();
    finish(r, cfg, Cache::NoStore, false)
}

/// Makes a response for one signed-in account holder (own pages only)
/// `no-store, private` and never indexed, whatever the page chose: it
/// depends on the session cookie.
pub fn private(mut r: Response) -> Response {
    let h = r.headers_mut();
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(crate::common::NO_STORE),
    );
    h.insert(
        "x-robots-tag",
        HeaderValue::from_static("noindex, nofollow"),
    );
    r
}

// ---------------------------------------------------------------------------
// Gates

/// A request that passed the gates.
pub struct Req<'a> {
    /// The web state: the pool, the limiter and the public UI's caches.
    pub st: &'a WebState,
    /// The config in force for this request.
    pub cfg: Arc<LoadedConfig>,
    /// The client address the request was limited by.
    pub addr: IpAddr,
    /// Own pages only: the signed-in account, the only one whose pages
    /// this request may open. `None` while the public UI is on.
    pub own: Option<Did>,
}

/// The address a request is limited by; the unspecified address when the
/// listener attached none.
pub(crate) fn client_addr(client: Option<ClientIp>) -> IpAddr {
    client.map_or(IpAddr::from([0, 0, 0, 0]), |c| c.ip)
}

/// Applies the toggle and the page's rate class, keyed by client address
/// for every caller. While the public UI is on, public pages do not look
/// at sessions. While it is off, a page exists only for a signed-in
/// account holder in own-pages-only mode ([`crate::selfview`]); which
/// pages that account may open is the route's check.
fn gate<'a>(
    st: &'a WebState,
    client: Option<ClientIp>,
    class: Class,
    headers: &axum::http::HeaderMap,
) -> Result<Req<'a>, (Arc<LoadedConfig>, Fail)> {
    let cfg = st.api.config.current();
    let own = if cfg.config.access.public_ui {
        None
    } else {
        match crate::selfview::signed_in(&st.public.selfview, &cfg.config, headers) {
            Some(d) => Some(d),
            None => return Err((cfg, Fail::Absent)),
        }
    };
    let limit = class.limit(&cfg.config, None);
    let addr = client_addr(client);
    if let Err((_, retry)) = st.api.limiter.check_ip(class, addr, limit) {
        farsight_api::metrics::rate_limited(class);
        return Err((cfg, Fail::Limited(retry)));
    }
    Ok(Req { st, cfg, addr, own })
}

impl Req<'_> {
    /// The config in force for this request: one snapshot, so a page
    /// never mixes two configs.
    pub fn config(&self) -> &Config {
        &self.cfg.config
    }

    /// The layout data of a page at `path`, as [`chrome`] builds it, with
    /// the "Sign out" button on a page made for a signed-in account.
    pub fn chrome(&self, og_title: &str, og_text: &'static str, path: &str) -> Chrome {
        Chrome {
            signed_in: self.own.is_some(),
            ..chrome(self.config(), og_title, og_text, path)
        }
    }

    /// Own pages only: whether this request may open `did`'s pages. Always
    /// while the public UI is on.
    pub fn may_open(&self, did: &Did) -> bool {
        self.own.as_ref().is_none_or(|o| o == did)
    }

    /// Takes a render slot and, for the page's queries (which run one at
    /// a time), a query slot as an anonymous API call takes it: one of
    /// the slots open to anonymous callers and one of the global read
    /// semaphore, each waiting at most 2 s. A page therefore never holds
    /// a slot kept for callers with a token.
    /// One address holds at most [`renders_per_address`] of the render
    /// slots; beyond that the answer is the rate limit's `429`, so one
    /// visitor's slow pages do not turn everyone else's into `503`.
    pub async fn render_slots(
        &self,
    ) -> Result<(Rendering<'_>, tokio::sync::OwnedSemaphorePermit), Fail> {
        let cfg = self.config();
        let limit = cfg
            .public_ui
            .query_concurrency
            .min(cfg.rate_limit.query_concurrency) as usize;
        let flight = self
            .st
            .public
            .rendering
            .try_enter(
                &farsight_api::ratelimit::site_key(self.addr),
                renders_per_address(limit),
            )
            .ok_or(Fail::Limited(1))?;
        let slot = self
            .st
            .public
            .render
            .acquire(limit, RENDER_WAIT)
            .await
            .ok_or(Fail::Busy)?;
        let (anon, permit) = farsight_api::anonymous_query_slots(&self.st.api)
            .await
            .ok_or(Fail::Busy)?;
        Ok((
            Rendering {
                _slot: slot,
                _flight: flight,
                _anon: anon,
            },
            permit,
        ))
    }

    /// The exclusion list for this request's config
    /// (`PublicState::withheld`).
    pub async fn withheld(&self) -> Result<Withheld, Fail> {
        Ok(self
            .st
            .public
            .withheld(&self.st.api.pool, &self.cfg)
            .await?)
    }
}

pub(crate) fn parse_did(p: Result<Path<String>, PathRejection>) -> Result<Did, Fail> {
    let bad = || Fail::Bad {
        message: "The address does not name a DID. Handles go through search.".into(),
        link: None,
    };
    let Path(s) = p.map_err(|_| bad())?;
    if s.len() > MAX_DID_SEGMENT {
        return Err(bad());
    }
    Did::parse(&s).map_err(|_| bad())
}

fn parse_list(p: Result<Path<(String, String)>, PathRejection>) -> Result<(Did, RecordKey), Fail> {
    let bad = || Fail::Bad {
        message: "The address does not name a list: it needs the owner's DID and the list's key."
            .into(),
        link: None,
    };
    let Path((d, r)) = p.map_err(|_| bad())?;
    if d.len() > MAX_DID_SEGMENT {
        return Err(bad());
    }
    Ok((
        Did::parse(&d).map_err(|_| bad())?,
        RecordKey::parse(&r).map_err(|_| bad())?,
    ))
}

/// The longest one public page may take: three statement timeouts
/// (`rate_limit.query_timeout`), and not under ten seconds. A page that
/// is not done by then is answered as busy and its work is dropped.
pub fn page_deadline(query_timeout: Duration) -> Duration {
    query_timeout.saturating_mul(3).max(Duration::from_secs(10))
}

/// Runs one public request: gates, the page, the failure page, metrics.
async fn serve<'a, F, Fut>(
    st: &'a WebState,
    page: Page,
    client: Option<axum::Extension<ClientIp>>,
    headers: &axum::http::HeaderMap,
    class: Class,
    f: F,
) -> Response
where
    F: FnOnce(Req<'a>) -> Fut,
    Fut: std::future::Future<Output = Result<Response, Fail>> + 'a,
{
    let started = Instant::now();
    let resp = match gate(st, client.map(|c| c.0), class, headers) {
        Err((cfg, f)) => fail(&cfg.config, f),
        Ok(req) => {
            let cfg = req.cfg.clone();
            let own = req.own.is_some();
            // One page is several reads, each with its own timeout: the
            // page as a whole gets a deadline too, so that a request
            // made to be slow (a far page, a filter that matches
            // nothing) gives its render slot back in bounded time.
            let within = page_deadline(cfg.config.rate_limit.query_timeout.get());
            let r = match tokio::time::timeout(within, f(req)).await {
                Ok(Ok(r)) => r,
                Ok(Err(f)) => fail(&cfg.config, f),
                Err(_) => fail(&cfg.config, Fail::Busy),
            };
            if own { private(r) } else { r }
        }
    };
    metrics::observe(page, resp.status(), started.elapsed());
    resp
}

// ---------------------------------------------------------------------------
// Routes

type St = State<Arc<WebState>>;
type Client = Option<axum::Extension<ClientIp>>;

/// The text page at `/` of an instance with neither UI.
const API_ONLY: &str = "Farsight\n\nThis instance exposes an ATProto block-graph API.\nSee \
                        https://atproto.com for protocol details.\n";

/// `GET /`: the public home while the public UI is on; while it is off
/// and the admin UI on, the account holders' sign-in, or the signed-in
/// account's own page (own pages only), or, where the hostname cannot
/// host the sign-in (an address, a single label, a port), the way to the
/// dashboard; with neither UI a few lines of text, so that an API-only
/// instance does not look broken.
/// Decided per request. Only the first is a public UI request (rate
/// class, metrics).
async fn root(
    State(st): St,
    headers: axum::http::HeaderMap,
    client: Client,
    RawQuery(q): RawQuery,
) -> Response {
    let cfg = st.api.config.current();
    if cfg.config.access.public_ui {
        let q = Params::parse(q.as_deref().unwrap_or(""));
        return serve(
            &st,
            Page::Home,
            client,
            &headers,
            Class::PublicUi,
            |r| async move { pages::home(&r, &q).await },
        )
        .await;
    }
    if crate::selfview::live(&cfg.config) {
        return crate::privacy::page(State(st), headers, client).await;
    }
    if cfg.admin_auth() != AdminAuth::Disabled {
        // Not permanent and not stored: turning the public UI on changes
        // what `/` is.
        return crate::common::redirect("/admin");
    }
    (
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=300"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        API_ONLY,
    )
        .into_response()
}

async fn search_route(
    State(st): St,
    headers: axum::http::HeaderMap,
    client: Client,
    RawQuery(q): RawQuery,
) -> Response {
    serve(
        &st,
        Page::Search,
        client,
        &headers,
        Class::UiLookup,
        |r| async move {
            // Own pages only: there is nothing to search for.
            if r.own.is_some() {
                return Err(Fail::Absent);
            }
            pages::search(&r, &Params::parse(q.as_deref().unwrap_or(""))).await
        },
    )
    .await
}

async fn did_route(
    State(st): St,
    headers: axum::http::HeaderMap,
    client: Client,
    path: Result<Path<String>, PathRejection>,
    RawQuery(q): RawQuery,
) -> Response {
    serve(
        &st,
        Page::Did,
        client,
        &headers,
        Class::PublicUi,
        |r| async move {
            let did = parse_did(path)?;
            if !r.may_open(&did) {
                return Err(Fail::Absent);
            }
            pages::did(&r, &did, &Params::parse(q.as_deref().unwrap_or(""))).await
        },
    )
    .await
}

async fn list_route(
    State(st): St,
    headers: axum::http::HeaderMap,
    client: Client,
    path: Result<Path<(String, String)>, PathRejection>,
    RawQuery(q): RawQuery,
) -> Response {
    serve(
        &st,
        Page::List,
        client,
        &headers,
        Class::PublicUi,
        |r| async move {
            let (owner, rkey) = parse_list(path)?;
            if !r.may_open(&owner) {
                return Err(Fail::Absent);
            }
            pages::list(
                &r,
                &owner,
                &rkey,
                &Params::parse(q.as_deref().unwrap_or("")),
            )
            .await
        },
    )
    .await
}

/// What crawlers may not fetch while the public UI is on and
/// `crawlable`: the admin UI and sign-in, the account holders' sign-in,
/// the wizard, the API, search and the card fragments, the health
/// endpoints. `Allow` comes last for crawlers that take the first match
/// rather than the longest.
const ROBOTS_CRAWLABLE: &str = "User-agent: *\nDisallow: /admin\nDisallow: /enter\nDisallow: \
                                /account\nDisallow: /setup\nDisallow: /xrpc/\nDisallow: \
                                /search\nDisallow: /card/\nDisallow: /health\nDisallow: \
                                /livez\nAllow: /\n";

/// The body of `/robots.txt`: nothing is offered to crawlers unless the
/// public UI is on and `crawlable`.
pub fn robots_body(cfg: &Config) -> &'static str {
    if cfg.access.public_ui && cfg.public_ui.crawlable {
        ROBOTS_CRAWLABLE
    } else {
        "User-agent: *\nDisallow: /\n"
    }
}

/// `GET /robots.txt`: served in every normal-mode configuration, the body
/// chosen from the config in force.
async fn robots(State(st): St) -> Response {
    let started = Instant::now();
    let cfg = st.api.config.current();
    let resp = (
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        robots_body(&cfg.config),
    )
        .into_response();
    metrics::observe(Page::Robots, resp.status(), started.elapsed());
    resp
}

/// The public UI's routes, `/` and `/robots.txt`.
pub fn router() -> Router<Arc<WebState>> {
    Router::new()
        .route("/", get(root))
        .route("/search", get(search_route))
        .route("/did/{did}", get(did_route))
        .route("/list/{did}/{rkey}", get(list_route))
        .route("/card/{did}", get(card::route))
        .route("/robots.txt", get(robots))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_count_is_remembered_for_its_lifetime_and_per_filter() {
        let memo = CountMemo::new(Duration::from_secs(30));
        let w = Withheld {
            dids: Arc::default(),
            ids: Arc::default(),
        };
        let key = |taken_down, find: Option<&Find>| {
            CountKey::new(Which::Section(0, 7, taken_down), &w, find)
        };
        let t0 = Instant::now();
        memo.put_at(key(false, None), 41, t0);
        assert_eq!(memo.get_at(&key(false, None), t0), Some(41));
        assert_eq!(
            memo.get_at(&key(false, None), t0 + Duration::from_secs(29)),
            Some(41)
        );
        assert_eq!(
            memo.get_at(&key(false, None), t0 + Duration::from_secs(30)),
            None
        );
        // Another switch, another filter, another exclusion list: other
        // counts.
        assert_eq!(memo.get_at(&key(true, None), t0), None);
        let find = Find {
            ids: Vec::new(),
            pattern: Some("%alice%".into()),
        };
        assert_eq!(memo.get_at(&key(false, Some(&find)), t0), None);
        let other = Withheld {
            dids: Arc::default(),
            ids: Arc::new(vec![ActorId::new(1)]),
        };
        assert_eq!(
            memo.get_at(
                &CountKey::new(Which::Section(0, 7, false), &other, None),
                t0
            ),
            None
        );
        assert_eq!(
            memo.get_at(&CountKey::new(Which::NamingLists(7), &w, None), t0),
            None
        );
        // The memo does not grow past its bound.
        for i in 0..(COUNT_MEMO_MAX as i64 + 10) {
            memo.put_at(CountKey::new(Which::NamingLists(i), &w, None), i, t0);
        }
        assert!(memo.len() <= COUNT_MEMO_MAX);
        // A lifetime of zero remembers nothing.
        let off = CountMemo::new(Duration::ZERO);
        off.put_at(key(false, None), 1, t0);
        assert!(off.is_empty());
    }

    #[test]
    fn one_address_renders_at_most_half_the_slots() {
        assert_eq!(renders_per_address(8), 4);
        assert_eq!(renders_per_address(3), 1);
        assert_eq!(renders_per_address(1), 1);
        assert_eq!(renders_per_address(0), 1);
    }

    #[test]
    fn robots_follow_the_settings() {
        let mut c = Config::default();
        assert_eq!(robots_body(&c), "User-agent: *\nDisallow: /\n");
        c.public_ui.crawlable = true;
        // Crawlable but off: still nothing.
        assert_eq!(robots_body(&c), "User-agent: *\nDisallow: /\n");
        c.access.public_ui = true;
        let b = robots_body(&c);
        let lines: Vec<&str> = b.lines().collect();
        assert_eq!(lines[0], "User-agent: *");
        for closed in [
            "/admin", "/enter", "/account", "/setup", "/xrpc/", "/search", "/card/", "/health",
            "/livez",
        ] {
            assert!(
                lines.contains(&format!("Disallow: {closed}").as_str()),
                "{closed}"
            );
        }
        // No rule is a prefix of a public page.
        for open in [
            "/",
            "/did/did:plc:x",
            "/list/did:plc:x/k",
            "/static/public.css",
        ] {
            assert!(
                !lines
                    .iter()
                    .filter_map(|l| l.strip_prefix("Disallow: "))
                    .any(|p| open.starts_with(p)),
                "{open}"
            );
        }
        // `Allow` comes after the narrower rules, for first-match parsers.
        assert_eq!(lines.last(), Some(&"Allow: /"));
        // Without the admin UI the body is the same: the paths are closed
        // either way.
        c.access.admin_ui = false;
        assert_eq!(robots_body(&c), b);
    }

    #[test]
    fn one_rule_for_hidden_and_excluded() {
        let w = Withheld {
            dids: Arc::new(["did:plc:excluded".to_owned()].into_iter().collect()),
            ids: Arc::new(vec![ActorId::new(7)]),
        };
        assert_eq!(
            w.reason("did:plc:excluded", Some(ActorStatus::Active)),
            Some(WithheldReason::OperatorExcluded)
        );
        for s in [
            ActorStatus::Deactivated,
            ActorStatus::Takendown,
            ActorStatus::Suspended,
            ActorStatus::Deleted,
        ] {
            assert_eq!(
                w.reason("did:plc:other", Some(s)),
                Some(WithheldReason::HiddenStatus)
            );
        }
        for s in [
            ActorStatus::Active,
            ActorStatus::Throttled,
            ActorStatus::Desynchronized,
            ActorStatus::Unknown,
        ] {
            assert_eq!(w.reason("did:plc:other", Some(s)), None);
        }
        // No row: shown (sections render empty with their coverage).
        assert_eq!(w.reason("did:plc:other", None), None);
    }

    #[test]
    fn the_opt_out_is_not_a_reason_rows_are_dropped_for() {
        // `Withheld` knows only the operator's list and the statuses: no
        // DID and no status makes it answer `SelfOptOut`, so `Shown::ok`,
        // which goes by it, never drops an opted-out account's row.
        let w = Withheld {
            dids: Arc::new(["did:plc:excluded".to_owned()].into_iter().collect()),
            ids: Arc::new(vec![ActorId::new(7)]),
        };
        let statuses = [
            None,
            Some(ActorStatus::Active),
            Some(ActorStatus::Deactivated),
            Some(ActorStatus::Takendown),
            Some(ActorStatus::Suspended),
            Some(ActorStatus::Deleted),
            Some(ActorStatus::Throttled),
            Some(ActorStatus::Desynchronized),
            Some(ActorStatus::Unknown),
        ];
        for did in ["did:plc:excluded", "did:plc:optedout", "did:web:a.example"] {
            for s in statuses {
                assert_ne!(w.reason(did, s), Some(WithheldReason::SelfOptOut));
            }
        }
        assert!(!w.excluded("did:plc:optedout"));
        // It has its own metric label.
        let labels: Vec<&str> = WithheldReason::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(
            labels,
            [
                "hidden_status",
                "operator_excluded",
                "self_opt_out",
                "list_taken_down"
            ]
        );
    }

    #[test]
    fn the_bar_is_the_same_for_every_visitor() {
        let mut c = Config::default();
        c.access.public_ui = true;
        c.server.hostname = "farsight.example".into();
        // The bar is rendered from the layout data, which `chrome` makes
        // from the config alone: it takes no request, so no `Host` header
        // and no cookie reaches it. Two renders are the same bytes, and
        // carry the plain link to `/account`, which is a link, not a form.
        let bar = |c: &Config| {
            let html = MessagePage {
                c: chrome(c, "Farsight at farsight.example", OG_INSTANCE, "/"),
                title: "t".into(),
                message: "m".into(),
                link: None,
            }
            .render()
            .unwrap();
            let nav = &html[html.find("<nav class=\"public-nav\"").unwrap()..];
            nav[..nav.find("</nav>").unwrap()].to_owned()
        };
        let a = bar(&c);
        assert_eq!(a, bar(&c));
        assert!(a.contains("<a class=\"nav-sign-in\" href=\"/account\">Sign in</a>"));
        assert_eq!(a.matches("<form").count(), 1, "the search form only");
        // Off, or without a hostname that can be signed in on: no link.
        c.public_ui.self_optout = false;
        assert!(!bar(&c).contains("/account"));
        c.public_ui.self_optout = true;
        c.server.hostname = "127.0.0.1".into();
        assert!(!bar(&c).contains("/account"));
    }

    #[test]
    fn headers_of_a_public_response() {
        let mut c = Config::default();
        let r = finish(StatusCode::OK.into_response(), &c, Cache::Public(30), true);
        assert_eq!(r.headers()[header::CACHE_CONTROL], "public, max-age=30");
        assert_eq!(r.headers()["x-robots-tag"], "noindex, nofollow");
        // Avatars are on by default: images may come from https origins.
        assert_eq!(r.headers()[header::CONTENT_SECURITY_POLICY], CSP_AVATARS);
        assert!(CSP_AVATARS.contains("img-src 'self' https:;"));
        assert!(CSP_AVATARS.contains("script-src 'self';") && !CSP_AVATARS.contains("unsafe"));
        c.public_ui.show_avatars = false;
        let r = finish(StatusCode::OK.into_response(), &c, Cache::Public(30), true);
        assert_eq!(r.headers()[header::CONTENT_SECURITY_POLICY], CSP);
        assert!(CSP.contains("img-src 'self';"));
        assert_eq!(r.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert_eq!(r.headers()[header::REFERRER_POLICY], "same-origin");
        c.public_ui.crawlable = true;
        let r = finish(StatusCode::OK.into_response(), &c, Cache::Public(30), true);
        assert!(r.headers().get("x-robots-tag").is_none());
        // Search, cards and errors are never offered, on any setting.
        let r = finish(StatusCode::OK.into_response(), &c, Cache::NoStore, false);
        assert_eq!(r.headers()["x-robots-tag"], "noindex, nofollow");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    }

    #[tokio::test]
    async fn render_gate_bounds_and_releases() {
        let g = RenderGate::default();
        let a = g.acquire(2, Duration::from_millis(10)).await.unwrap();
        let _b = g.acquire(2, Duration::from_millis(10)).await.unwrap();
        assert!(g.acquire(2, Duration::from_millis(20)).await.is_none());
        assert_eq!(g.active(), 2);
        drop(a);
        assert!(g.acquire(2, Duration::from_millis(20)).await.is_some());
        assert_eq!(g.active(), 1);
    }
}
