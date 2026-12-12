//! API metric names (see `docs/design/operations.md`). The exporter is
//! installed by the server.

/// `farsight_query_requests_total{endpoint,status}`.
pub const QUERY_REQUESTS: &str = "farsight_query_requests_total";
/// `farsight_query_duration_seconds{endpoint}`.
pub const QUERY_DURATION: &str = "farsight_query_duration_seconds";
/// `farsight_rate_limited_total{class}`.
pub const RATE_LIMITED: &str = "farsight_rate_limited_total";
/// `farsight_coverage_exceptions{kind}`.
pub const COVERAGE_EXCEPTIONS: &str = "farsight_coverage_exceptions";
/// `farsight_lists{state}`.
pub const LISTS: &str = "farsight_lists";
/// `farsight_coverage_snapshot_age_seconds`: time since the coverage
/// snapshot that responses are composed on was read.
pub const SNAPSHOT_AGE: &str = "farsight_coverage_snapshot_age_seconds";
/// `farsight_follow_checks_total{outcome}`: requests to the AppView asking
/// whether a list's subscriber follows the account it names
/// ([`crate::follows`]); `outcome` is `answered` or `failed`.
pub const FOLLOW_CHECKS: &str = "farsight_follow_checks_total";

/// Every API metric.
pub const ALL: [&str; 7] = [
    QUERY_REQUESTS,
    QUERY_DURATION,
    RATE_LIMITED,
    COVERAGE_EXCEPTIONS,
    LISTS,
    SNAPSHOT_AGE,
    FOLLOW_CHECKS,
];

/// Counts one rate-limited request of `class`.
pub fn rate_limited(class: crate::ratelimit::Class) {
    metrics::counter!(RATE_LIMITED, "class" => class.label()).increment(1);
}

/// Counts one follow check request to the AppView.
pub fn follow_check(answered: bool) {
    let outcome = if answered { "answered" } else { "failed" };
    metrics::counter!(FOLLOW_CHECKS, "outcome" => outcome).increment(1);
}

/// Registers every series at zero so it is visible before first use.
pub fn register() {
    use crate::ratelimit::Class;
    for c in [
        Class::AnonRead,
        Class::KeyRead,
        Class::AdminBackfill,
        Class::KeyBackfill,
        Class::UiLookup,
        Class::UiLogin,
        Class::UiLoginStart,
        Class::PublicUi,
        Class::PublicCard,
        Class::Optout,
        Class::OptoutStart,
    ] {
        metrics::counter!(RATE_LIMITED, "class" => c.label()).increment(0);
    }
    for s in farsight_storage::codes::TrackState::ALL {
        metrics::gauge!(LISTS, "state" => s.api_name()).set(0.0);
    }
    for outcome in ["answered", "failed"] {
        metrics::counter!(FOLLOW_CHECKS, "outcome" => outcome).increment(0);
    }
    for e in crate::Endpoint::ALL {
        metrics::counter!(QUERY_REQUESTS, "endpoint" => e.label(), "status" => "200").increment(0);
    }
}
