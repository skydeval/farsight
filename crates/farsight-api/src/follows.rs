//! Follows cancel list blocks (`[follow_exceptions]`, see
//! `docs/design/api.md`): an account that subscribes to a moderation list
//! naming another account does not block it while it follows it. That is
//! how Bluesky applies a list block, decided at read time from the current
//! follows; a direct block is not affected.
//!
//! Farsight asks the configured AppView
//! (`app.bsky.graph.getRelationships`, up to [`BATCH`] accounts a request)
//! whether one account follows the others, for the pairs of an answer that
//! hold list blocks. Answers are kept for `cache_ttl` per pair, and the
//! requests share a budget of their own (`rps`). A pair that could not be
//! asked about (no budget, an error, past the deadline) is unknown, and its
//! list blocks count, as they did before the rule: the caller marks the
//! answer partial for it.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use farsight_core::bucket::{Bucket, Rate};
use farsight_core::config::Config;
use farsight_core::net::{OutboundClient, SafeClient};
use serde_json::Value;
use url::Url;

/// Accounts per `getRelationships` request (the AppView's limit).
pub const BATCH: usize = 30;
/// The longest one answer waits for the AppView, all its requests
/// together.
pub const DEADLINE: Duration = Duration::from_secs(3);
/// Pairs remembered at once; past it, expired ones are dropped, and if
/// that is not enough the cache starts again empty.
pub const MAX_CACHED: usize = 200_000;
/// The reason a `checkBlocks` party is partial for when whether a list
/// block is cancelled by a follow could not be found out.
pub const FOLLOWS_UNKNOWN: &str = "follows_unknown";

/// What the AppView says about one pair, from the asking account's side.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Follows {
    /// The account asked about from follows the other.
    pub following: bool,
    /// The other follows it.
    pub followed_by: bool,
}

/// The AppView client, its cache and its budget.
#[derive(Debug)]
pub struct FollowChecker {
    client: SafeClient,
    cache: Mutex<HashMap<(String, String), (Instant, Follows)>>,
    bucket: Mutex<Option<Bucket>>,
}

impl FollowChecker {
    /// A checker that asks through `client`.
    pub fn new(client: SafeClient) -> FollowChecker {
        FollowChecker {
            client,
            cache: Mutex::new(HashMap::new()),
            bucket: Mutex::new(None),
        }
    }

    fn take(&self, cfg: &Config, now: Instant) -> bool {
        let rate = Rate::one_second(f64::from(cfg.follow_exceptions.rps.max(1)));
        let mut b = self.bucket.lock().unwrap_or_else(|e| e.into_inner());
        b.get_or_insert_with(|| Bucket::full(rate, now))
            .take(now, rate)
    }

    /// What the AppView says about `actor` and each of `others`. An other
    /// missing from the map is unknown.
    pub async fn relationships(
        &self,
        cfg: &Config,
        actor: &str,
        others: &[String],
    ) -> HashMap<String, Follows> {
        let ttl = cfg.follow_exceptions.cache_ttl.get();
        let start = Instant::now();
        let mut out = HashMap::new();
        let mut missing = Vec::new();
        {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            for o in others {
                match cache.get(&(actor.to_owned(), o.clone())) {
                    Some((at, f)) if start.saturating_duration_since(*at) < ttl => {
                        out.insert(o.clone(), *f);
                    }
                    _ => missing.push(o.clone()),
                }
            }
        }
        for chunk in missing.chunks(BATCH) {
            let left = DEADLINE.saturating_sub(start.elapsed());
            if left.is_zero() || !self.take(cfg, Instant::now()) {
                break;
            }
            let Some(url) = request_url(&cfg.follow_exceptions.appview_url, actor, chunk) else {
                break;
            };
            let answer = match tokio::time::timeout(left, self.client.get(&url)).await {
                Ok(Ok(r)) if r.status == 200 => serde_json::from_slice::<Value>(&r.body).ok(),
                _ => None,
            };
            let Some(answer) = answer else {
                crate::metrics::follow_check(false);
                continue;
            };
            crate::metrics::follow_check(true);
            let got = parse(&answer, chunk);
            let now = Instant::now();
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.len() + got.len() > MAX_CACHED {
                cache.retain(|_, (at, _)| now.saturating_duration_since(*at) < ttl);
                if cache.len() + got.len() > MAX_CACHED {
                    cache.clear();
                }
            }
            for (o, f) in got {
                cache.insert((actor.to_owned(), o.clone()), (now, f));
                out.insert(o, f);
            }
        }
        out
    }
}

/// `…/xrpc/app.bsky.graph.getRelationships?actor=…&others=…`.
fn request_url(base: &str, actor: &str, others: &[String]) -> Option<Url> {
    let mut u = Url::parse(&format!(
        "{}/xrpc/app.bsky.graph.getRelationships",
        base.trim_end_matches('/')
    ))
    .ok()?;
    {
        let mut q = u.query_pairs_mut();
        q.append_pair("actor", actor);
        for o in others {
            q.append_pair("others", o);
        }
    }
    Some(u)
}

/// The pairs an answer settles: each asked-about account the answer names,
/// as a relationship (with `following` / `followedBy` present or not) or
/// as not found (neither). An account the answer leaves out stays unknown.
fn parse(answer: &Value, asked: &[String]) -> Vec<(String, Follows)> {
    let Some(rels) = answer["relationships"].as_array() else {
        return Vec::new();
    };
    rels.iter()
        .filter_map(|r| {
            let did = r["did"].as_str().or_else(|| r["actor"].as_str())?;
            let did = asked.iter().find(|a| a.as_str() == did)?;
            Some((
                did.clone(),
                Follows {
                    following: r["following"].is_string(),
                    followed_by: r["followedBy"].is_string(),
                },
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "did:plc:cccccccccccccccccccccccc";

    #[test]
    fn the_request_names_the_actor_and_every_other() {
        let u = request_url("https://appview.example/", A, &[B.into(), C.into()]).unwrap();
        assert_eq!(
            u.as_str(),
            format!(
                "https://appview.example/xrpc/app.bsky.graph.getRelationships?actor={}&others={}&others={}",
                A.replace(':', "%3A"),
                B.replace(':', "%3A"),
                C.replace(':', "%3A")
            )
        );
    }

    #[test]
    fn an_answer_settles_the_pairs_it_names() {
        let asked = [
            B.to_owned(),
            C.to_owned(),
            "did:plc:dddddddddddddddddddddddd".to_owned(),
        ];
        let answer = json!({
            "actor": A,
            "relationships": [
                {"$type": "app.bsky.graph.defs#relationship", "did": B,
                 "following": "at://a/app.bsky.graph.follow/1"},
                {"$type": "app.bsky.graph.defs#relationship", "did": C,
                 "followedBy": "at://c/app.bsky.graph.follow/2",
                 "blockingByList": "at://x/app.bsky.graph.list/3"},
                {"$type": "app.bsky.graph.defs#notFoundActor", "actor": "did:plc:dddddddddddddddddddddddd", "notFound": true},
                {"did": "did:plc:eeeeeeeeeeeeeeeeeeeeeeee", "following": "x"}
            ]
        });
        let got: HashMap<String, Follows> = parse(&answer, &asked).into_iter().collect();
        assert_eq!(got.len(), 3);
        assert_eq!(
            got[B],
            Follows {
                following: true,
                followed_by: false
            }
        );
        assert_eq!(
            got[C],
            Follows {
                following: false,
                followed_by: true
            }
        );
        assert_eq!(got["did:plc:dddddddddddddddddddddddd"], Follows::default());
        assert!(parse(&json!({"error": "x"}), &asked).is_empty());
    }
}
