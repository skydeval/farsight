//! The stable read queries (see `docs/design/api.md`) with their coverage
//! (see `docs/design/coverage.md`).

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use farsight_core::{AtUri, Collection, ListPurpose};
use farsight_storage::codes::{ActorStatus, Protocol, RecordState, TrackState};
use farsight_storage::coverage::{GlobalSnapshot, Level};
use farsight_storage::ids::{ActorId, ListId};
use farsight_storage::queries::{self, ActorCoverage, ActorRef, ListInfo};
use serde_json::{Map, Value, json};
use sqlx::PgConnection;

use crate::error::XrpcError;
use crate::freshness::{Cov, SubjectKind, View, list_state_reason, ts};
use crate::params::{Params, purpose_filter};
use crate::{ApiState, Reply, cursor};

/// The snapshot, or `503 Overloaded` before the first read.
pub fn snapshot(st: &ApiState) -> Result<Arc<GlobalSnapshot>, XrpcError> {
    st.snapshot
        .get()
        .ok_or_else(|| XrpcError::overloaded("coverage snapshot not ready yet"))
}

pub(crate) fn view<'a>(st: &ApiState, snap: &'a GlobalSnapshot) -> View<'a> {
    View {
        snap,
        lag: st
            .config
            .current()
            .config
            .firehose
            .tuning
            .synthetic_gap_lag
            .get(),
    }
}

/// Harness hook: `_sleep=<seconds>` holds the query slot inside the read
/// transaction (semaphore and `statement_timeout` checks of the harness).
#[cfg(feature = "harness")]
async fn harness_sleep(conn: &mut PgConnection, p: &Params) -> Result<(), XrpcError> {
    if let Some(s) = p.get("_sleep").and_then(|s| s.parse::<f64>().ok()) {
        sqlx::query("SELECT pg_sleep($1)")
            .bind(s)
            .execute(conn)
            .await?;
    }
    Ok(())
}

#[cfg(not(feature = "harness"))]
async fn harness_sleep(_conn: &mut PgConnection, _p: &Params) -> Result<(), XrpcError> {
    Ok(())
}

fn opt_ts(t: Option<DateTime<Utc>>) -> Option<String> {
    t.map(ts)
}

fn insert_opt(m: &mut Map<String, Value>, k: &str, v: Option<impl Into<Value>>) {
    if let Some(v) = v {
        m.insert(k.to_owned(), v.into());
    }
}

fn uri(did: &str, collection: Collection, rkey: &str) -> String {
    format!("at://{did}/{}/{rkey}", collection.nsid())
}

/// The API name of a stored purpose; a row without one reads `other`.
fn purpose_name(purpose: Option<ListPurpose>) -> &'static str {
    purpose.unwrap_or(ListPurpose::Other).api_name()
}

/// Stands for an account Farsight has no row for. Ids start at 1, so no
/// row or reference holds it and every read keyed by it finds nothing.
pub(crate) const NO_ACTOR: ActorId = ActorId::new(-1);

/// `query.getIncomingBlocks`.
pub async fn get_incoming_blocks(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    let actor = p.did("actor")?;
    let limit = p.limit()?;
    let after = cursor::id_rkey(p.get("cursor"))?;
    let inc = p.bool("includeInactive")?;
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let a = queries::actor(&mut tx, &actor).await?;
    let (rows, ac) = match a {
        Some(a) => (
            queries::incoming_blocks(
                &mut tx,
                a.id,
                inc,
                after.as_ref().map(|(i, r)| (ActorId::new(*i), r.as_str())),
                limit,
            )
            .await?,
            Some(queries::actor_coverage(&mut tx, a.id).await?),
        ),
        None => (Vec::new(), None),
    };
    tx.rollback().await?;
    let (cov, _) = v.network_or_subject(Collection::Block, ac.as_ref(), SubjectKind::Block);
    let blocks: Vec<Value> = rows
        .iter()
        .map(|b| {
            let mut m = Map::new();
            m.insert("did".into(), json!(b.did));
            m.insert("uri".into(), json!(uri(&b.did, Collection::Block, &b.rkey)));
            insert_opt(&mut m, "createdAt", opt_ts(b.created_at));
            Value::Object(m)
        })
        .collect();
    let mut body = Map::new();
    body.insert("actor".into(), json!(actor.as_str()));
    body.insert("blocks".into(), Value::Array(blocks));
    if rows.len() as i64 == limit {
        let last = rows.last().expect("non-empty");
        body.insert(
            "cursor".into(),
            json!(cursor::encode(&[
                json!(last.author_id.get()),
                json!(last.rkey)
            ])),
        );
    }
    body.insert(
        "freshness".into(),
        v.render(&cov, Utc::now(), st.source_lag()),
    );
    Ok(Reply::ok(Value::Object(body)))
}

/// Composite scope for X with the live rule of the snapshot.
async fn composite(
    v: &View<'_>,
    conn: &mut PgConnection,
    x: Option<(ActorRef, &ActorCoverage)>,
) -> Result<Cov, XrpcError> {
    let (mut c, subject) = v.network_or_subject(
        Collection::ListBlock,
        x.map(|(_, ac)| ac),
        SubjectKind::ListChain,
    );
    if let Some((a, ac)) = x {
        let nc = queries::naming_coverage(conn, a.id).await?;
        if nc.unfetched {
            c.partial("list_pending");
        } else if nc.min_fetched_witness.is_some() && !v.covered(nc.min_fetched_witness) {
            c.partial(v.uncovered_reason());
        }
        // Live rule: a list naming X that turned pending after the snapshot
        // is excluded and makes the response partial.
        if nc
            .live_pending
            .iter()
            .any(|id| v.snap.pending.considered_ids.binary_search(id).is_err())
        {
            c.partial("list_pending");
        }
        if subject {
            for (state, readmits) in queries::subject_list_states(conn, a.id).await? {
                if let Some(r) = list_state_reason(state, readmits) {
                    c.partial(r);
                }
            }
            if v.snap.pending.considered > 0
                && let Some(d) = ac.discovered_witness
            {
                c.cap_indexed(d);
                c.note("list_pending");
            }
        }
    }
    if !subject {
        v.apply_pending_table(&mut c);
    }
    Ok(c)
}

/// `query.getIncomingListBlocks`.
pub async fn get_incoming_list_blocks(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    let actor = p.did("actor")?;
    let limit = p.limit()?;
    let after = cursor::id_id_rkey(p.get("cursor"))?;
    let inc = p.bool("includeInactive")?;
    let purpose = purpose_filter(p.get("purpose"))?;
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let a = queries::actor(&mut tx, &actor).await?;
    let (rows, cov) = match a {
        Some(a) => {
            let rows = queries::incoming_list_blocks(
                &mut tx,
                a.id,
                inc,
                purpose,
                after
                    .as_ref()
                    .map(|(l, b, r)| (ListId::new(*l), ActorId::new(*b), r.as_str())),
                limit,
            )
            .await?;
            let ac = queries::actor_coverage(&mut tx, a.id).await?;
            let cov = composite(&v, &mut tx, Some((a, &ac))).await?;
            (rows, cov)
        }
        None => (Vec::new(), composite(&v, &mut tx, None).await?),
    };
    tx.rollback().await?;
    // A listblock whose author follows the actor does not block it: asked
    // of the AppView for the page's blockers ([`crate::follows`]).
    let mut blockers: Vec<String> = rows.iter().map(|r| r.blocker.clone()).collect();
    blockers.sort();
    blockers.dedup();
    let follows = if blockers.is_empty() {
        Default::default()
    } else {
        let cfg = st.config.current();
        st.follows
            .relationships(&cfg.config, actor.as_str(), &blockers)
            .await
    };
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut m = Map::new();
            m.insert(
                "list".into(),
                json!(uri(&r.list.owner_did, Collection::List, &r.list.rkey)),
            );
            m.insert("listPurpose".into(), json!(purpose_name(r.list.purpose)));
            insert_opt(&mut m, "listName", r.list.name.clone());
            if r.list.taken_down {
                m.insert("listTakenDown".into(), json!(true));
            }
            match follows.get(&r.blocker) {
                Some(f) if f.followed_by => {
                    m.insert("excepted".into(), json!(true));
                }
                Some(_) => {}
                None => {
                    m.insert("exceptedUnknown".into(), json!(true));
                }
            }
            m.insert("blocker".into(), json!(r.blocker));
            m.insert(
                "listblockUri".into(),
                json!(uri(&r.blocker, Collection::ListBlock, &r.rkey)),
            );
            insert_opt(&mut m, "createdAt", opt_ts(r.created_at));
            Value::Object(m)
        })
        .collect();
    let mut body = Map::new();
    body.insert("actor".into(), json!(actor.as_str()));
    body.insert("items".into(), Value::Array(items));
    if rows.len() as i64 == limit {
        let last = rows.last().expect("non-empty");
        body.insert(
            "cursor".into(),
            json!(cursor::encode(&[
                json!(last.list.id.get()),
                json!(last.author_id.get()),
                json!(last.rkey)
            ])),
        );
    }
    body.insert(
        "freshness".into(),
        v.render(&cov, Utc::now(), st.source_lag()),
    );
    Ok(Reply::ok(Value::Object(body)))
}

/// `query.getListsNaming`.
pub async fn get_lists_naming(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    let actor = p.did("actor")?;
    let limit = p.limit()?;
    let after = cursor::id(p.get("cursor"))?;
    let inc = p.bool("includeInactive")?;
    let purpose = purpose_filter(p.get("purpose"))?;
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let a = queries::actor(&mut tx, &actor).await?;
    let (rows, cov) = match a {
        Some(a) => {
            let rows =
                queries::lists_naming(&mut tx, a.id, inc, purpose, after.map(ListId::new), limit)
                    .await?;
            let ac = queries::actor_coverage(&mut tx, a.id).await?;
            let cov = composite(&v, &mut tx, Some((a, &ac))).await?;
            (rows, cov)
        }
        None => (Vec::new(), composite(&v, &mut tx, None).await?),
    };
    tx.rollback().await?;
    let lists: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut m = Map::new();
            m.insert(
                "uri".into(),
                json!(uri(&r.list.owner_did, Collection::List, &r.list.rkey)),
            );
            m.insert("purpose".into(), json!(purpose_name(r.list.purpose)));
            insert_opt(&mut m, "name", r.list.name.clone());
            if r.list.taken_down {
                m.insert("takenDown".into(), json!(true));
            }
            m.insert("listblockCount".into(), json!(r.listblock_count));
            insert_opt(&mut m, "addedAt", opt_ts(r.added_at));
            m.insert(
                "itemUri".into(),
                json!(uri(&r.list.owner_did, Collection::ListItem, &r.item_rkey)),
            );
            Value::Object(m)
        })
        .collect();
    let mut body = Map::new();
    body.insert("actor".into(), json!(actor.as_str()));
    body.insert("lists".into(), Value::Array(lists));
    if rows.len() as i64 == limit {
        let last = rows.last().expect("non-empty");
        body.insert(
            "cursor".into(),
            json!(cursor::encode(&[json!(last.list.id.get())])),
        );
    }
    body.insert(
        "freshness".into(),
        v.render(&cov, Utc::now(), st.source_lag()),
    );
    Ok(Reply::ok(Value::Object(body)))
}

/// Whether the session is on v2 without an open v1 interval.
fn on_v2(s: &GlobalSnapshot) -> bool {
    s.firehose.protocol == Some(Protocol::V2)
        && !s.gaps.iter().any(|g| {
            g.cause == farsight_storage::codes::GapCause::SyncUnavailable && g.to_at.is_none()
        })
}

/// What `getListMembers` says of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListReport {
    /// The `state` reported.
    pub state: TrackState,
    /// Whether members are returned.
    pub serves: bool,
    /// Whether the list's own facts (`purpose`, `name`, `capped`,
    /// `listblockCount`) are reported.
    pub facts: bool,
}

/// Decides what `getListMembers` says of the list `info` (`None` for a
/// list Farsight has no row for).
///
/// A list is authored by its owner, so a hidden owner hides it: the list
/// is reported `unavailable`, the state of a list whose owner is
/// inactive, with no members and none of its facts. Reporting its stored
/// state instead would present a `ready` list with an empty membership,
/// which reads as a list known to be empty. `any_owner` is for a caller
/// that applies its own rule to hidden owners and wants the stored state.
pub fn list_report(info: Option<&ListInfo>, any_owner: bool) -> ListReport {
    let Some(info) = info else {
        return ListReport {
            state: TrackState::Untracked,
            serves: false,
            facts: false,
        };
    };
    let hidden = info.owner_status.is_hidden();
    if hidden && !any_owner {
        return ListReport {
            state: TrackState::Unavailable,
            serves: false,
            facts: false,
        };
    }
    let state = info.reported_state();
    ListReport {
        state,
        serves: matches!(state, TrackState::Ready | TrackState::Retained) && !hidden,
        facts: true,
    }
}

/// The state a list's coverage is worked out from. Coverage describes
/// the members a response returns, and a hidden owner's list returns
/// none under either rule of [`list_report`]: its coverage is that of an
/// `unavailable` list even where its stored state is the one reported.
/// "Complete" over members that are withheld would read as a list known
/// to be empty.
pub fn scope_state(info: Option<&ListInfo>, reported: TrackState) -> TrackState {
    if info.is_some_and(|i| i.owner_status.is_hidden()) {
        TrackState::Unavailable
    } else {
        reported
    }
}

/// List scope: the coverage of one list's membership, from the state it
/// is reported in ([`list_report`]) or, for a hidden owner's list, from
/// [`scope_state`]. `info` is `None` for a list Farsight
/// has no row for. A `ready` or `retained` list is complete since its
/// fetch, unless the firehose has not covered the time since or the
/// session lacks sync events; a list that is not tracked falls back to
/// network scope for `listblock`.
pub fn list_scope(v: &View<'_>, info: Option<&ListInfo>, state: TrackState) -> Cov {
    let a = v.applied_through();
    let base = |level| Cov {
        level,
        complete_since: None,
        reasons: BTreeSet::new(),
        indexed_at: a,
    };
    match (state, info) {
        (TrackState::Ready | TrackState::Retained, Some(info)) => {
            let mut c = base(Level::Complete);
            c.complete_since = info.fetched_witness;
            if !v.covered(info.fetched_witness) {
                c.partial(v.uncovered_reason());
            }
            if !on_v2(v.snap) {
                c.partial("sync_events_unavailable");
            }
            if info.capped {
                c.note("list_capped");
            }
            c
        }
        (TrackState::Pending, _) => {
            let mut c = base(Level::Complete);
            c.partial("list_pending");
            c
        }
        (TrackState::Unavailable, _) => {
            let mut c = base(Level::Complete);
            c.note("list_unavailable");
            c
        }
        (TrackState::Missing | TrackState::Dead, _) => {
            let mut c = base(Level::Complete);
            c.note("list_missing");
            c
        }
        (TrackState::Deferred, _) => {
            let mut c = base(Level::Complete);
            c.note("list_deferred");
            c
        }
        // A served state without a row does not occur; it claims no more
        // than a list that is not tracked.
        (TrackState::Untracked | TrackState::Purging, _)
        | (TrackState::Ready | TrackState::Retained, None) => {
            let mut n = v.network(Collection::ListBlock);
            n.note("list_not_tracked");
            n
        }
    }
}

/// `query.getListMembers`.
pub async fn get_list_members(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    list_members(st, p, false).await
}

/// [`get_list_members`] for the pages of the web UI, which decide for
/// themselves what to show of a list whose owner is hidden: such a list
/// keeps its stored state and its facts here, and still returns no
/// members.
pub async fn get_list_members_any_owner(
    st: &Arc<ApiState>,
    p: &Params,
) -> Result<Reply, XrpcError> {
    list_members(st, p, true).await
}

async fn list_members(st: &Arc<ApiState>, p: &Params, any_owner: bool) -> Result<Reply, XrpcError> {
    let raw = p
        .get("list")
        .ok_or_else(|| XrpcError::invalid("missing required parameter `list`"))?;
    let list = AtUri::parse(raw).map_err(|e| XrpcError::invalid(format!("`list`: {e}")))?;
    if list.indexed_collection() != Some(Collection::List) {
        return Err(XrpcError::invalid(
            "`list` must be an app.bsky.graph.list record URI",
        ));
    }
    let limit = p.limit()?;
    let after = cursor::id_rkey(p.get("cursor"))?;
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let info = queries::list_info(&mut tx, &list.authority, list.rkey.as_str()).await?;
    let report = list_report(info.as_ref(), any_owner);
    let state = report.state;
    let members = match (&info, report.serves) {
        (Some(i), true) => {
            queries::list_members(
                &mut tx,
                i.id,
                after.as_ref().map(|(s, r)| (ActorId::new(*s), r.as_str())),
                limit,
            )
            .await?
        }
        _ => Vec::new(),
    };
    tx.rollback().await?;
    let cov = list_scope(&v, info.as_ref(), scope_state(info.as_ref(), state));
    // The list's own facts, unless its owner hides it.
    let facts = info.as_ref().filter(|_| report.facts);
    let mut body = Map::new();
    body.insert("list".into(), json!(raw));
    body.insert("state".into(), json!(state.api_name()));
    body.insert("capped".into(), json!(facts.is_some_and(|i| i.capped)));
    if let Some(i) = facts {
        if i.record_state == RecordState::Present {
            body.insert("purpose".into(), json!(purpose_name(i.purpose)));
        }
        insert_opt(&mut body, "name", i.name.clone());
        if i.taken_down_since.is_some() {
            body.insert("takenDown".into(), json!(true));
        }
    }
    body.insert(
        "listblockCount".into(),
        json!(facts.map_or(0, |i| i.listblock_count)),
    );
    let owner = list.authority.as_str().to_owned();
    body.insert(
        "members".into(),
        Value::Array(
            members
                .iter()
                .map(|m| {
                    let mut o = Map::new();
                    o.insert("did".into(), json!(m.did));
                    o.insert(
                        "itemUri".into(),
                        json!(uri(&owner, Collection::ListItem, &m.item_rkey)),
                    );
                    insert_opt(&mut o, "addedAt", opt_ts(m.added_at));
                    Value::Object(o)
                })
                .collect(),
        ),
    );
    if members.len() as i64 == limit {
        let last = members.last().expect("non-empty");
        body.insert(
            "cursor".into(),
            json!(cursor::encode(&[
                json!(last.subject_id.get()),
                json!(last.item_rkey)
            ])),
        );
    }
    body.insert(
        "freshness".into(),
        v.render(&cov, Utc::now(), st.source_lag()),
    );
    Ok(Reply::ok(Value::Object(body)))
}

/// Whether a listblocked list of a party bears on coverage: its record
/// is not deleted and its owner is shown.
fn list_relevant(l: &queries::PartyList, inc: bool) -> bool {
    l.record_state != RecordState::Deleted && (inc || !l.owner_status.is_hidden())
}

/// The X side of `checkBlocks` at response level: network or subject
/// scope for blocks and the list chain, X's last clean listing while the
/// network is not complete, X's debts, and the state of every list X
/// listblocks. `rows` must hold X's listblocks (`check_rows`). The public
/// UI reads the same value for an account's outgoing blocks.
pub(crate) fn actor_side_coverage(
    v: &View<'_>,
    ac: Option<&ActorCoverage>,
    x_id: ActorId,
    x_debt: bool,
    rows: &queries::CheckRows,
    inc: bool,
) -> Cov {
    let (cb, _) = v.network_or_subject(Collection::Block, ac, SubjectKind::Block);
    let (cl, _) = v.network_or_subject(Collection::ListBlock, ac, SubjectKind::ListChain);
    let net_complete = v.network(Collection::Block).level == Level::Complete
        && v.network(Collection::ListBlock).level == Level::Complete;
    let mut c = cb.combine(cl);
    if !net_complete && !v.covered(ac.and_then(|a| a.clean_witness)) {
        c.partial("sweep_incomplete");
    }
    if x_debt {
        c.partial("party_debt");
    }
    if rows.truncated.contains(&x_id) {
        c.partial(LISTBLOCKS_TRUNCATED);
    }
    for l in rows
        .listblocks
        .get(&x_id)
        .into_iter()
        .flatten()
        .filter_map(|l| rows.lists.get(l))
        .filter(|l| list_relevant(l, inc))
    {
        if l.capped && l.track_state.is_tracked() {
            c.partial("list_capped");
        }
        if let Some(r) = list_state_reason(l.track_state, l.readmits()) {
            c.partial(r);
        }
        if matches!(l.track_state, TrackState::Ready | TrackState::Retained)
            && !v.covered(l.fetched_witness)
        {
            c.partial(v.uncovered_reason());
        }
    }
    c
}

/// Maximum `others` per `checkBlocks` call.
pub const MAX_OTHERS: usize = 100;

/// Most list URIs one direction of a `checkBlocks` result names. A
/// relation through more lists says `listsTruncated`.
pub const MAX_RELATION_LISTS: usize = 100;

/// The reason a `checkBlocks` party is `partial` for when it listblocks
/// more lists than one call weighs
/// ([`queries::CHECK_LISTS_PER_PARTY`]).
pub const LISTBLOCKS_TRUNCATED: &str = "listblocks_truncated";

/// One direction of a `checkBlocks` pair: the blocks one party holds
/// against the other.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Relation {
    /// A direct block record exists.
    pub direct: bool,
    /// The lists that name the blocked party and that the blocking party
    /// listblocks, sorted, at most [`MAX_RELATION_LISTS`].
    pub lists: Vec<String>,
    /// More lists than `lists` holds carry the relation.
    pub lists_truncated: bool,
    /// Those of `lists` that are marked taken down (the configured
    /// AppView no longer serves them), in the same order.
    pub taken_down: Vec<String>,
    /// The lists whose block the blocking party's follow of the blocked
    /// party cancels ([`crate::follows`]): not a block, kept as data.
    pub excepted: Vec<String>,
}

impl Relation {
    /// Whether the direction holds any block. An excepted list is not one.
    pub fn any(&self) -> bool {
        self.direct || !self.lists.is_empty()
    }

    /// Whether there is anything to report: a block, or a list block a
    /// follow cancels.
    pub fn reported(&self) -> bool {
        self.any() || !self.excepted.is_empty()
    }

    /// The blocking party follows the blocked one: its list blocks are
    /// cancelled and move to `excepted`. A direct block stays.
    pub fn except(&mut self) {
        self.excepted = std::mem::take(&mut self.lists);
        self.taken_down.clear();
    }

    /// The `#relation` object. `listsTruncated`, `takenDown` and
    /// `exceptedLists` are present only when set.
    pub fn json(&self) -> Value {
        let mut m = Map::new();
        m.insert("direct".into(), json!(self.direct));
        m.insert("lists".into(), json!(self.lists));
        if self.lists_truncated {
            m.insert("listsTruncated".into(), json!(true));
        }
        if !self.taken_down.is_empty() {
            m.insert("takenDown".into(), json!(self.taken_down));
        }
        if !self.excepted.is_empty() {
            m.insert("exceptedLists".into(), json!(self.excepted));
        }
        Value::Object(m)
    }
}

/// The rows of one `checkBlocks` call, indexed for its pairs. Every pair
/// is answered with one lookup per list its blocking party listblocks,
/// so the whole answer costs time in proportion to the rows read.
pub(crate) struct PairIndex<'a> {
    rows: &'a queries::CheckRows,
    direct: std::collections::HashSet<(ActorId, ActorId)>,
    inc: bool,
}

impl<'a> PairIndex<'a> {
    /// Indexes `rows`; `inc` includes the blocks of hidden accounts.
    pub fn new(rows: &'a queries::CheckRows, inc: bool) -> PairIndex<'a> {
        PairIndex {
            rows,
            direct: rows.direct.iter().map(|(a, s, _)| (*a, *s)).collect(),
            inc,
        }
    }

    fn hidden(&self, id: ActorId) -> bool {
        self.rows
            .status
            .get(&id)
            .copied()
            .unwrap_or(ActorStatus::Active)
            .is_hidden()
    }

    /// The blocks `author` holds against `subject`.
    pub fn relation(&self, author: ActorId, subject: ActorId) -> Relation {
        if !self.inc && self.hidden(author) {
            return Relation::default();
        }
        let mut lists: Vec<(String, bool)> = self
            .rows
            .listblocks
            .get(&author)
            .into_iter()
            .flatten()
            .filter(|l| self.rows.items.contains(&(**l, subject)))
            .filter_map(|l| self.rows.lists.get(l))
            .filter(|l| l.blocks(self.inc))
            .map(|l| (uri(&l.owner_did, Collection::List, &l.rkey), l.taken_down))
            .collect();
        lists.sort();
        let lists_truncated = lists.len() > MAX_RELATION_LISTS;
        lists.truncate(MAX_RELATION_LISTS);
        let taken_down = lists
            .iter()
            .filter(|(_, t)| *t)
            .map(|(u, _)| u.clone())
            .collect();
        Relation {
            direct: self.direct.contains(&(author, subject)),
            lists: lists.into_iter().map(|(u, _)| u).collect(),
            lists_truncated,
            taken_down,
            excepted: Vec::new(),
        }
    }
}

/// `query.checkBlocks` (per-result coverage).
pub async fn check_blocks(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    let x = p.did("actor")?;
    let raw_others = p.all("others");
    if raw_others.is_empty() {
        return Err(XrpcError::invalid("missing required parameter `others`"));
    }
    if raw_others.len() > MAX_OTHERS {
        return Err(XrpcError::invalid(format!(
            "`others` takes at most {MAX_OTHERS} DIDs"
        )));
    }
    let mut others: Vec<String> = Vec::new();
    for o in raw_others {
        let d = crate::params::parse_did("others", o)?;
        if !others.iter().any(|e| e == d.as_str()) {
            others.push(d.into_string());
        }
    }
    let inc = p.bool("includeInactive")?;
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let xa = queries::actor(&mut tx, &x).await?;
    let oa = queries::actors(&mut tx, &others).await?;
    let x_id = xa.map_or(NO_ACTOR, |a| a.id);
    let other_ids: Vec<ActorId> = others
        .iter()
        .filter_map(|d| oa.get(d).map(|a| a.id))
        .collect();
    let rows = queries::check_rows(&mut tx, x_id, &other_ids).await?;
    let mut party_ids = other_ids.clone();
    if xa.is_some() {
        party_ids.push(x_id);
    }
    let debts = farsight_storage::debts::debts_for(&mut *tx, &party_ids).await?;
    let ac = match xa {
        Some(a) => Some(queries::actor_coverage(&mut tx, a.id).await?),
        None => None,
    };
    tx.rollback().await?;

    let pairs = PairIndex::new(&rows, inc);
    let mut relations: Vec<(&String, Relation, Relation)> = Vec::new();
    for d in &others {
        let Some(o) = oa.get(d) else { continue };
        relations.push((d, pairs.relation(o.id, x_id), pairs.relation(x_id, o.id)));
    }
    // A list block does not count while its subscriber follows the
    // account the list names: asked of the AppView for the pairs that
    // have one. One that could not be asked about counts, and the pair is
    // partial for it.
    let with_lists: Vec<String> = relations
        .iter()
        .filter(|(_, b, by)| !b.lists.is_empty() || !by.lists.is_empty())
        .map(|(d, _, _)| (*d).clone())
        .collect();
    let follows = if with_lists.is_empty() {
        Default::default()
    } else {
        let cfg = st.config.current();
        st.follows
            .relationships(&cfg.config, x.as_str(), &with_lists)
            .await
    };
    let mut follows_unknown: std::collections::HashSet<String> = Default::default();
    let mut results = Vec::new();
    for (d, mut blocks_actor, mut blocked_by_actor) in relations {
        if !blocks_actor.lists.is_empty() || !blocked_by_actor.lists.is_empty() {
            match follows.get(d) {
                Some(f) => {
                    // The other party follows the actor: its lists do not
                    // block the actor; and the other way round.
                    if f.followed_by {
                        blocks_actor.except();
                    }
                    if f.following {
                        blocked_by_actor.except();
                    }
                }
                None => {
                    follows_unknown.insert(d.clone());
                }
            }
        }
        if blocks_actor.reported() || blocked_by_actor.reported() {
            results.push(json!({
                "did": d,
                "blocksActor": blocks_actor.json(),
                "blockedByActor": blocked_by_actor.json(),
            }));
        }
    }

    // Response-level coverage: what is common to every pair.
    let x_debt = xa.is_some() && debts.get(&x_id).is_some_and(|d| !d.is_empty());
    let c = actor_side_coverage(&v, ac.as_ref(), x_id, x_debt, &rows, inc);
    let relevant = |l: &queries::PartyList| list_relevant(l, inc);
    // Per pair.
    let mut partial_for = Vec::new();
    for d in &others {
        let Some(o) = oa.get(d) else { continue };
        let mut reasons: BTreeSet<&'static str> = BTreeSet::new();
        if debts.get(&o.id).is_some_and(|d| !d.is_empty()) {
            reasons.insert("party_debt");
        }
        if rows.truncated.contains(&o.id) {
            reasons.insert(LISTBLOCKS_TRUNCATED);
        }
        if follows_unknown.contains(d) {
            reasons.insert(crate::follows::FOLLOWS_UNKNOWN);
        }
        for l in rows
            .listblocks
            .get(&o.id)
            .into_iter()
            .flatten()
            .filter_map(|l| rows.lists.get(l))
            .filter(|l| relevant(l))
        {
            if l.capped && l.track_state.is_tracked() {
                reasons.insert("list_capped");
            }
            if let Some(r) = list_state_reason(l.track_state, l.readmits()) {
                reasons.insert(r);
            }
            if matches!(l.track_state, TrackState::Ready | TrackState::Retained)
                && rows.items.contains(&(l.id, x_id))
                && !v.covered(l.fetched_witness)
            {
                reasons.insert(v.uncovered_reason());
            }
        }
        if !reasons.is_empty() {
            partial_for
                .push(json!({ "did": d, "reasons": reasons.into_iter().collect::<Vec<_>>() }));
        }
    }
    let body = json!({
        "actor": x.as_str(),
        "results": results,
        "partialFor": partial_for,
        "freshness": v.render(&c, Utc::now(), st.source_lag()),
    });
    Ok(Reply::ok(body))
}

/// `backfill.sweep.state` in `getStats`: where the latest cycle stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepState {
    /// The cycle has finished.
    Completed,
    /// The cycle is open and `backfill.sweep.enabled` is off.
    Paused,
    /// The cycle is open and the sweep is on.
    Running,
}

impl SweepState {
    /// The state as `backfill.sweep.state` spells it.
    pub const fn api_name(self) -> &'static str {
        match self {
            SweepState::Completed => "completed",
            SweepState::Paused => "paused",
            SweepState::Running => "running",
        }
    }
}

/// `query.getStats`.
pub async fn get_stats(st: &Arc<ApiState>, p: &Params) -> Result<Reply, XrpcError> {
    let snap = snapshot(st)?;
    let v = view(st, &snap);
    let cfg = st.config.current();
    let mut tx = st.read_tx().await?;
    harness_sleep(&mut tx, p).await?;
    let counts = queries::counts(&mut tx).await?;
    let bf = queries::backfill_overview(&mut tx).await?;
    tx.rollback().await?;
    let now = Utc::now();
    let mut firehose = Map::new();
    firehose.insert("connected".into(), json!(snap.firehose.connected));
    if let Some(p) = snap.firehose.protocol {
        firehose.insert("protocol".into(), json!(p.api_name()));
    }
    if let Some(a) = snap.firehose.applied_through {
        firehose.insert("lagSeconds".into(), json!(crate::freshness::secs(now - a)));
    }
    if let Some(l) = st.source_lag() {
        firehose.insert("sourceLagSeconds".into(), json!(l));
    }
    firehose.insert(
        "openGaps".into(),
        json!(
            snap.gaps
                .iter()
                .filter(|g| g.healed_witness.is_none())
                .count()
        ),
    );
    let mut backfill = Map::new();
    if let Some(c) = &bf.cycle {
        let mut s = Map::new();
        s.insert("cycle".into(), json!(c.id.get()));
        s.insert("source".into(), json!(c.source.as_str()));
        let state = if c.completed_at.is_some() {
            SweepState::Completed
        } else if !cfg.config.backfill.sweep.enabled {
            SweepState::Paused
        } else {
            SweepState::Running
        };
        s.insert("state".into(), json!(state.api_name()));
        // A member is settled when it was listed or given up as
        // unreachable: both are the cycle's work done. A completed cycle
        // has settled every member, whatever its total was estimated at.
        let settled = c.done + c.failed_terminal;
        s.insert("unreachable".into(), json!(c.failed_terminal));
        if let Some(total) = c.total_est.filter(|t| *t > 0) {
            let progress = if c.completed_at.is_some() {
                1.0
            } else {
                ((settled as f64 / total as f64).min(1.0) * 1000.0).round() / 1000.0
            };
            s.insert("progress".into(), json!(progress));
            if c.completed_at.is_none() && bf.repos_last_hour > 0 {
                let remaining = (total - settled).max(0);
                s.insert(
                    "etaSeconds".into(),
                    json!(remaining * 3600 / bf.repos_last_hour),
                );
            }
        }
        insert_opt(&mut s, "completedAt", opt_ts(c.completed_at));
        backfill.insert("sweep".into(), Value::Object(s));
    }
    backfill.insert(
        "queue".into(),
        json!({ "onDemand": bf.queue_by_tier[0], "active": bf.queue_by_tier[1] }),
    );
    backfill.insert("reposPerHour".into(), json!(bf.repos_last_hour));
    let cov = v.global();
    let detail = json!({
        "exceptions": v.exceptions(),
        "queueByTier": bf.queue_by_tier,
        "storageRefusalActive": snap.storage_refusal_active,
        "pendingListsConsidered": snap.pending.considered,
        "gaps": snap.gaps.iter().filter(|g| g.healed_witness.is_none()).map(|g| json!({
            "from": ts(g.from_at),
            "to": g.to_at.map(ts),
            "cause": g.cause.api_name(),
        })).collect::<Vec<_>>(),
    });
    let body = json!({
        "service": {
            "version": st.version,
            "hostname": cfg.config.server.hostname,
            "contact": cfg.config.server.contact,
        },
        "counts": {
            "blocks": counts.blocks,
            "listBlocks": counts.list_blocks,
            "lists": counts.lists,
            "trackedLists": counts.tracked_lists,
            "listItems": counts.list_items,
            "actors": counts.actors,
        },
        "firehose": Value::Object(firehose),
        "backfill": Value::Object(backfill),
        "freshness": v.render(&cov, now, st.source_lag()),
        "detail": detail,
    });
    Ok(Reply::ok(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(track_state: TrackState, owner_status: ActorStatus) -> ListInfo {
        ListInfo {
            id: ListId::new(1),
            owner_did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".into(),
            owner_status,
            rkey: "3k2abc".into(),
            record_state: RecordState::Present,
            purpose: Some(ListPurpose::Mod),
            name: Some("a list".into()),
            listblock_count: 7,
            track_state,
            capped: false,
            item_count: 3,
            fetched_witness: None,
            purge_then: None,
            admitted_at: None,
            taken_down_since: None,
        }
    }

    /// Rows in which each of `parties` listblocks every one of `lists`
    /// lists, and every list names every party and `x`.
    fn dense_rows(x: ActorId, parties: &[ActorId], lists: i64) -> queries::CheckRows {
        let mut rows = queries::CheckRows::default();
        for l in 0..lists {
            let id = ListId::new(l);
            rows.lists.insert(
                id,
                queries::PartyList {
                    id,
                    owner_did: "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".into(),
                    owner_status: ActorStatus::Active,
                    rkey: format!("l{l:08}"),
                    track_state: TrackState::Ready,
                    record_state: RecordState::Present,
                    capped: false,
                    purge_then: None,
                    listblock_count: 1,
                    fetched_witness: None,
                    taken_down: false,
                },
            );
            rows.items.insert((id, x));
            for p in parties {
                rows.items.insert((id, *p));
            }
        }
        let all: Vec<ListId> = (0..lists).map(ListId::new).collect();
        for p in parties.iter().chain(std::iter::once(&x)) {
            rows.listblocks.insert(*p, all.clone());
            rows.status.insert(*p, ActorStatus::Active);
        }
        rows
    }

    #[test]
    fn a_pair_is_answered_from_the_lists_and_blocks_between_its_two_parties() {
        let (x, a, b) = (ActorId::new(1), ActorId::new(2), ActorId::new(3));
        let mut rows = dense_rows(x, &[a], 3);
        // `b` listblocks one list, which names nobody of the call.
        rows.listblocks.insert(b, vec![ListId::new(7)]);
        rows.status.insert(b, ActorStatus::Active);
        rows.direct.push((b, x, ActorStatus::Active));
        let pairs = PairIndex::new(&rows, false);
        let r = pairs.relation(a, x);
        assert!(!r.direct && !r.lists_truncated);
        assert_eq!(
            r.lists,
            [0, 1, 2].map(|l| format!(
                "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.graph.list/l{l:08}"
            ))
        );
        assert_eq!(pairs.relation(x, a).lists.len(), 3);
        let r = pairs.relation(b, x);
        assert!(r.direct && r.lists.is_empty() && r.any());
        assert!(!pairs.relation(x, b).any());
        assert_eq!(
            r.json(),
            json!({ "direct": true, "lists": [] }),
            "listsTruncated is absent unless set"
        );
        // A hidden author's blocks are left out unless asked for.
        rows.status.insert(b, ActorStatus::Takendown);
        assert!(!PairIndex::new(&rows, false).relation(b, x).any());
        assert!(PairIndex::new(&rows, true).relation(b, x).direct);
    }

    #[test]
    fn a_relation_names_its_taken_down_lists_and_still_counts_them() {
        let (x, a) = (ActorId::new(1), ActorId::new(2));
        let mut rows = dense_rows(x, &[a], 3);
        let r = PairIndex::new(&rows, false).relation(a, x);
        assert!(r.taken_down.is_empty());
        assert!(r.json().get("takenDown").is_none(), "absent unless set");
        if let Some(l) = rows.lists.get_mut(&ListId::new(1)) {
            l.taken_down = true;
        }
        let r = PairIndex::new(&rows, false).relation(a, x);
        assert_eq!(r.lists.len(), 3, "a taken-down list still blocks");
        assert_eq!(r.taken_down, [r.lists[1].clone()]);
        assert_eq!(r.json()["takenDown"], json!([r.lists[1]]));
    }

    #[test]
    fn a_follow_moves_list_blocks_to_excepted_and_leaves_a_direct_block() {
        let mut r = Relation {
            direct: true,
            lists: vec!["at://l1".into()],
            lists_truncated: false,
            taken_down: vec!["at://l1".into()],
            excepted: Vec::new(),
        };
        r.except();
        assert!(r.any());
        assert_eq!(
            r.json(),
            json!({"direct": true, "lists": [], "exceptedLists": ["at://l1"]})
        );
        let mut l = Relation {
            lists: vec!["at://l2".into()],
            ..Relation::default()
        };
        assert!(l.json().get("exceptedLists").is_none());
        l.except();
        assert!(!l.any() && l.reported());
        assert!(!Relation::default().reported());
    }

    #[test]
    fn a_relation_names_a_bounded_number_of_lists_and_says_when_there_are_more() {
        let (x, a) = (ActorId::new(1), ActorId::new(2));
        let at = MAX_RELATION_LISTS as i64;
        let rows = dense_rows(x, &[a], at);
        let r = PairIndex::new(&rows, false).relation(a, x);
        assert_eq!(
            (r.lists.len(), r.lists_truncated),
            (MAX_RELATION_LISTS, false)
        );
        let rows = dense_rows(x, &[a], at + 1);
        let r = PairIndex::new(&rows, false).relation(a, x);
        assert_eq!(
            (r.lists.len(), r.lists_truncated),
            (MAX_RELATION_LISTS, true)
        );
        assert_eq!(r.json()["listsTruncated"], json!(true));
        // The lists named are the first in URI order, whatever order the
        // rows came in.
        assert!(r.lists.windows(2).all(|w| w[0] < w[1]));
        assert!(r.lists[0].ends_with("/l00000000"));
    }

    #[test]
    fn the_cost_of_an_answer_grows_with_its_rows_and_not_with_their_square() {
        // 100 others and the viewer listblock the same lists, each of
        // which names all of them. With one scan of the items per list
        // and pair this size takes hours; indexed it is 4 million set
        // lookups.
        let x = ActorId::new(1);
        let others: Vec<ActorId> = (2..102).map(ActorId::new).collect();
        let lists = 20_000;
        let rows = dense_rows(x, &others, lists);
        let started = std::time::Instant::now();
        let pairs = PairIndex::new(&rows, false);
        let mut named = 0;
        for o in &others {
            let (to, from) = (pairs.relation(*o, x), pairs.relation(x, *o));
            assert!(to.lists_truncated && from.lists_truncated);
            named += to.lists.len() + from.lists.len();
        }
        assert_eq!(named, 2 * 100 * MAX_RELATION_LISTS);
        let took = started.elapsed();
        assert!(
            took < std::time::Duration::from_secs(60),
            "assembling took {took:?}"
        );
    }

    #[test]
    fn a_hidden_owner_hides_the_list() {
        for status in ActorStatus::ALL {
            for state in TrackState::ALL {
                let i = info(*state, *status);
                let r = list_report(Some(&i), false);
                if status.is_hidden() {
                    // Never `ready` with no members, which would read as
                    // a list known to be empty; and none of its facts.
                    assert_eq!(
                        r,
                        ListReport {
                            state: TrackState::Unavailable,
                            serves: false,
                            facts: false
                        },
                        "{status:?} {state:?}"
                    );
                } else {
                    assert_eq!(r.state, i.reported_state());
                    assert!(r.facts);
                    assert_eq!(
                        r.serves,
                        matches!(state, TrackState::Ready | TrackState::Retained)
                    );
                }
                // A page that applies its own rule gets the stored state,
                // and members only where the API would serve them.
                let own = list_report(Some(&i), true);
                assert_eq!(own.state, i.reported_state());
                assert!(own.facts);
                assert_eq!(own.serves, r.serves);
                // Under either rule the coverage is that of the members
                // returned: of an unavailable list when the owner is
                // hidden, never "complete" over members that are withheld.
                for reported in [r.state, own.state] {
                    let scoped = scope_state(Some(&i), reported);
                    if status.is_hidden() {
                        assert_eq!(scoped, TrackState::Unavailable, "{status:?} {state:?}");
                    } else {
                        assert_eq!(scoped, reported);
                    }
                }
            }
        }
        assert_eq!(
            scope_state(None, TrackState::Untracked),
            TrackState::Untracked
        );
        assert_eq!(
            list_report(None, false),
            ListReport {
                state: TrackState::Untracked,
                serves: false,
                facts: false
            }
        );
    }
}
