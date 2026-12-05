# Public UI

Farsight can serve a public lookup site from the same binary: search by
handle, DID, `at://` URI or bsky.app link, then a page per account (who
blocks it, which listblocked lists name it) and per list (members, who
blocks it).

It is **off by default**, and served at the root of the hostname: `/`,
`/did/<did>`, `/list/<did>/<rkey>`, `/search`. Turn it on in the wizard
or in Settings → Public UI; either way Farsight first shows what
becomes reachable without login and asks you to confirm. It needs
`access.reads = "public"`: a public site in front of a gated API is not
a supported combination. It does not depend on the admin UI: with
`access.admin_ui = false` the instance serves the public site and
nothing else in a browser.

## The home page

With the public UI on, `/` is its home page: the instance's
description, the search box, three totals (blocks
indexed, lists tracked, accounts seen; the counts `getStats` gives) and
a short guide to the tabs and the account tags, which its heading
("How to read a page") opens and closes. The other public pages have
the same guide behind a button of that name in the bar.

With `show_top_blockers` or `show_top_blocked` on, the home page also
has top lists: see "Top lists" below.

With the public UI off, `/` is a sign-in where account holders see
their own pages and nothing else: see "Own pages only" below. On an
instance with neither interface it shows a few lines of text.

## What it shows, and what it never shows

- **Inactive accounts.** A table leaves out accounts that are
  deactivated or deleted. An account its host has **suspended** is
  shown, tagged "suspended". An account its host has **taken down**
  (tagged "taken down") is left out until the visitor ticks "Show taken down accounts"
  (`?takendown=1`); the heading gives both numbers, "4,114 (6,234 counting
  taken-down accounts)". The switch keeps the page the table is on; an
  address that names a page past a table's end is answered with its
  last page. The page of a suspended or taken-down account
  itself stays withheld.
- **Accounts that are not shown.** Deactivated, suspended, taken-down
  and deleted accounts have no page; which of them appear in rows is
  under "Inactive accounts". You can withhold more accounts with
  `excluded_dids`: they have no page, appear in no row and get the
  same neutral notice. Exclusion changes what the public pages show, nothing
  else: the API still returns the data. Account holders can also
  withhold their own pages: see "Account holders' sign-in" below.
- **Lists an AppView has taken down.** If you turn on the taken-down
  list checks (`[backfill.list_takedowns]` in the config, off by
  default), the backfill process asks an AppView, Bluesky's public one
  unless you name another, whether it still serves each subscribed
  list. A list it no longer serves, although its record still exists,
  is marked:
  - its page shows its name, its owner and a "Taken down" mark, and
    neither its members nor its subscribers;
  - in an account's tables its name is plain text with the mark, and
    not a link.

  The API still counts the list and says it is marked. The admin
  dashboard shows how many lists are marked and how the last check
  went. See
  [list-indexing.md](../design/list-indexing.md#lists-an-appview-has-taken-down).
- **Outgoing blocks** (`show_outgoing_blocks`, off by default): the
  blocks an account has made ("Blocking"), and the lists it subscribes
  to as block lists ("Blocking Lists"; only lists this instance
  serves). The admin DID lookup shows the subscriptions whatever this
  is set to.
- **No record addresses.** Public tables do not show `at://` record
  URIs, and no button copies an identifier. The admin lookup pages
  have a copy button for each record, and a link to it if you set
  `record_viewer_url` (a URL template with `{authority}`,
  `{collection}` and `{rkey}`).
- **Removed records are not public.** Blocks and list memberships
  Farsight stored and later removed are on admin pages, reached from
  the DID and list lookups after login.
- **No coverage detail.** A public page prints no coverage level. It
  says "None on record at this instance" for an empty section, says so
  when a list is not indexed, and states "Last updated" once, in its
  footer.
  The admin pages state coverage in full: in "Alerts" and on the lookup
  pages.
- **Search engines** are asked to stay out unless you set `crawlable`.
  Search, cards and error pages are never offered.
- **Link previews** carry a title, a fixed description and one static
  image, never data: a count in a preview is a stale claim with no date.

## Top lists

Two rankings for the home page, each off by default and switched on
separately.

- **Top blockers** (`show_top_blockers`): the 20 accounts that have
  made the most blocks.
- **Most blocked** (`show_top_blocked`): the 20 accounts that the most
  others block directly. Blocks through lists are not counted. This
  names accounts on the instance's front page; consider whether you
  want that.

They sit side by side on two tabs, "Last 24H" and "All Time"
(`/?tab=alltime`), each table with ten rows and the other ten behind
"Show more".

- **They are counted once a day, at 05:00 EST** (10:00 UTC; 06:00
  during daylight time), in the background. The page reads the stored
  result. Nothing is counted
  while both switches are off; after switching one on, the lists appear
  within a few minutes. "Most blocked" of all time reads every stored
  block: about a minute and a half, and a few GB of temporary files,
  for 150 million blocks.
- **"Last 24H"** is the day that ended at the last 05:00 EST:
  blocks this instance stored during it whose own date is within a day
  of when they arrived, and that are still stored when it is counted.
  Old blocks read by the backfill do not count, nor does a block that
  was made and removed again. Counting starts with the version that has
  this feature: its first day is partial.
- **Counts are of what this instance stores.** An account past its
  per-author storage cap has made more blocks than the list shows.
- **The page's usual rule applies.** Excluded, deactivated, deleted and
  taken-down accounts are left out and the next ones move up; a
  suspended account is shown with its tag.

## Account holders' sign-in

With `self_optout` on (the default) and a hostname that is a domain
name, every public page's bar ends with a plain **Sign in** link to
`/account`. There anyone can sign in with their own ATProto account
(the scope is `atproto` only: it proves who they are and gives
Farsight no access to the account) and choose to **withhold their own
pages** on this instance:

- their account page and the pages of the lists they own answer the
  same neutral notice as an excluded account's, and their profile card
  is not shown;
- rows naming them on other pages, and the top lists, keep them, as
  plain text with no link, avatar or card, so the counts do not
  change. Unlike `excluded_dids`, an opt-out does not remove rows;
- the API, the admin pages and the indexing are unchanged.

It applies to this instance only. Signing in again shows the choice
and lets the holder reverse it. Your dashboard shows how many accounts
have opted out and nothing about which: the table `public_optouts`
holds the DID alone, and no log line or metric names one. Emptying the
table shows every opted-out account's pages again, so do not.

Each sign-in makes your instance contact the account's own servers:
the handle's host, the DID document, and the account's authorization
server. These requests go through the same safe client as everything
else, are bounded by their own rate classes (`optout`, five a minute
per address; `optout_start`, one a second for the whole instance) and
by a 10-second deadline, and do not draw on the handle or card
budgets. Set `self_optout = false` to remove the page and the link;
opt-outs already stored are still honoured, but nobody can reverse
one until it is on again.

## Own pages only

With the public UI switched off, the site does not close: it lets
people see who blocks them, and nothing more. There is no setting for
this; it is what "off" means on an instance with the admin UI on and a
hostname that is a domain name. Then:

- `/` is a sign-in page. Anyone can sign in with their own ATProto
  account, the same way as above (scope `atproto` only).
- After signing in they see their own account's page: who blocks them
  directly, which lists they are on, and who blocks them through each
  list, with the counts. They can also open the pages of lists they
  own. Every other account on those pages is plain text, other
  people's lists are named without a link, and every other page,
  search included, answers 404. Nobody can browse from their page to
  anyone else's.
- The session lasts 12 hours unused and 7 days at most, is held in
  memory only (a restart signs everyone out), and nothing records who
  signed in. A **Sign out** button ends it.
- The same contact with the visitor's own servers, rate classes and
  deadlines apply as above.

This is the website only. With `access.reads = "public"` the API
still answers anyone about any account; set `reads = "api_key"` if
that should change too, and give keys to the clients that need them.

## What visitors' browsers and Farsight fetch from others

- **Avatars come from Bluesky's image service** (`show_avatars` and
  `avatar_thumbnails`, both on by default). A visitor's browser loads
  each avatar, and a list's image, as a thumbnail of a few kB from
  `cdn.bsky.app`, which it keeps for a week. That service sees the
  visitor's address, as it does for anyone using Bluesky; no
  account's own server does. An image appears only if the service
  has it. Set `show_avatars` to `false` and visitors' browsers talk
  only to your instance; cards keep everything else.
- **Originals from each account's server** (`avatar_thumbnails =
  false`). The browser then loads the original upload from the
  account's own server instead: about 300 kB on average, up to 1 MB.
  **That server's operator sees the visitor's address and the time.**
  On a page listing who blocks an account, a blocker who runs their
  own server can log who looks. Either way Farsight stores which
  image an account uses (table `avatar_cache`, read again after a
  day), so a card does not read the profile record every time, and
  never the image.
- **Profile cards.** Resting the pointer on an account in a row (or
  focusing it with the keyboard) opens a card with its avatar, verified
  handle, DID and the date the DID was created, with its age. Farsight
  fetches that from the PLC directory and the account's own server
  when the card is asked for. Of it, it stores the verified handle and
  which image the avatar is, never the image. Touch devices get no
  cards.
- **A list's description and image.** A list page shows the
  description its owner gave it, as plain text (no links, at most 300
  characters), and its image. Farsight stores the text and which image
  it is; the image itself is fetched by the visitor's browser (from
  the image service, or from the owner's server: see above), and only with
  `show_avatars`.

## Handles

- **Handles.** A row shows the handle only once Farsight has verified
  it in both directions. A background worker checks the accounts a
  page is about to show (`handle_warming_enabled`, on by default) at
  `handle_rps` checks a second (20 by default; each is up to two
  requests, to the PLC directory and to the handle's own host). A
  public table leaves out an account that has not been checked yet,
  says how many it left out, and adds them in place as they pass: at
  20 a second a page of 50 accounts nobody has seen is complete in
  about three seconds. An account whose check finds no valid handle is
  shown as its DID. The result of every check is stored (table
  `handle_cache`) and survives a restart. A handle verified more than
  seven days ago is still shown and is verified again in the
  background. If that check cannot reach the hosts, the old handle
  stays. If it shows that the handle is no longer the account's (the
  account's document names another handle or none, or the handle now
  resolves to another account), the handle is removed at once and the
  row shows the DID: handles change hands, and an account's blocks are
  never shown under a name someone else may now hold. To start over,
  `DELETE FROM handle_cache;`. With `handle_warming_enabled = false`
  nothing does that background work: no row is held back, an account
  not seen before shows as a DID (unless its own page or card is
  opened), and a stored handle is never checked again.
- **The handle pass.** With `handle_pass_rps` above 0 (off by
  default) Farsight checks the handle of every account it holds, in
  the background, so that a page's rows have their handles before
  anyone opens it. Accounts the firehose reports an identity change
  for are checked first (table `handle_due`); then the pass walks the
  accounts in the order they were stored, skipping deactivated and
  deleted ones and those already answered. It keeps its own pace,
  apart from `handle_rps`: at 10 a second, ten million accounts take
  about twelve days, around the clock, and each check is up to two
  requests to servers Farsight does not run (the PLC directory and
  the handle's host). When most checks of a batch establish nothing
  it waits, a minute at first and up to half an hour; an account
  whose check established nothing is checked once more afterwards
  before "nothing to show" is stored for it. A check that
  shows the account's document no longer names the stored handle, or
  that the handle now belongs to another account, removes the stored
  handle; an unreachable host does not. Progress:
  `farsight_handle_pass_position` (the account id reached),
  `farsight_handle_pass_total{outcome}` and
  `farsight_handle_pass_laps_total` on the metrics listener. A restart
  begins the walk again and passes over answered accounts without a
  request.
- **A lodestar instance.** [Lodestar](../design/lodestar.md) is a
  read-only copy of the PLC directory that has already verified every
  handle and re-checks each one weekly; skydeval runs one at
  `https://lodestar.nearhorizon.app`. Name one under Settings →
  Identity source (`backfill.lodestar_url`) and Farsight asks it first
  for handles, cards and the History tab, in one request where it
  would otherwise make up to three, and falls back to the PLC
  directory and its own checks for whatever it cannot answer. The
  handle sync (`public_ui.lodestar_sync_rps`, one request a second by
  default) then reads the handles of every account you hold from it,
  1,000 at a time, so the stored handles follow lodestar's weekly
  re-checks without anyone opening a page.

## How the pages behave

- **Tabs.** An account or list page shows one table at a time, chosen
  with tabs under its header (`?tab=…`). A list page has "Members" and
  "Subscribers": the accounts that subscribe to the list as a block
  list. Mute subscriptions are private and never appear.
- **Pages.** Every table shows 50 rows with numbered page controls.
  They are plain links with the page in the address (`?page=2`, and
  `lists`, `out`, `outlists`, `subscribers` for a page's other tables).
  The count in a table's heading is the real number, counted with the
  page's filters on every view.
- **Kept current.** A page left open in a visible tab reads itself
  again once a minute and updates its counts and its "Last updated"
  line: the totals on the home page, the count in each table's heading
  on an account's or a list's page. The rows shown do not move under
  the reader; a reload brings the new ones. A table filtered with the
  Find box is not read again.
- **Newest first.** Tables are sorted by creation time. That time is
  the author's own claim, so the order uses the earlier of it and the
  moment Farsight first stored the record: a record dated in the future
  sits where it arrived, not at the top.
- **Filter box.** Each table of an account page has a box that filters
  it (`?find=…`) across all its pages, by DID or by part of a handle.
  Only handles this instance has verified are matched; pressing Enter
  on a whole handle resolves it and finds the account either way.
- **History.** A "History" tab lists the handles and hosts the account
  has had, as the PLC directory's log records them. The handles are
  what the account claimed at the time; they are not verified. The log
  is read only when the tab is opened: one request to the PLC
  directory, under the profile-card budget.
- **Browser tab.** Every page's browser tab is titled "Farsight" with
  the same icon; it does not name the account or list on screen. The
  preview tags of a shared link still do.
- **Times** are sent as UTC and shown in the visitor's own timezone by
  the page's script.
- Pages are safe to cache at the edge (they do not depend on the
  visitor; the `/account` pages, which do, are never cached), carry a
  strict Content-Security-Policy with no inline
  script, and need no JavaScript to read.
- **Load from one visitor is bounded.** A table's count is read at
  most once in 30 seconds, whatever address the page is asked for
  under, and one visitor's address renders at most half of
  `query_concurrency` pages at once; past that it gets "Too many
  requests" while other visitors are served.
- **Names are shown without invisible characters.** Control
  characters, text-direction overrides and zero-width characters are
  left out of list names, descriptions and handles as they are shown,
  so two names cannot be made to look alike with characters nobody
  can see. (A joiner that an emoji sequence or a script needs stays.)
- **Images only from public hosts.** An avatar or a list's image is
  named only on an `https` server with a public domain name. An
  account that names a private address or a local name as its server
  gets a card without an image, so a page never makes a visitor's
  browser contact something inside the visitor's own network.

## Settings

Every `[public_ui]` key applies on save, without a restart:

```toml
[access]
public_ui = false                 # the toggle; off: sign-in at /, own pages only

[public_ui]
instance_description = ""         # plain text on the home page
contact = ""                      # "" = server.contact; no public page shows it
show_outgoing_blocks = false
show_top_blockers = false         # home page: the accounts that block the most
show_top_blocked = false          # home page: the accounts that are blocked the most
record_viewer_url = ""            # admin lookup pages; "" = records are not links
show_avatars = true               # false = cards carry no image
avatar_thumbnails = true          # false = originals from each account's server, whose operator sees the visitor
card_rps = 4                      # cards fetched per second, all visitors
card_burst = 8
show_opengraph_image = true
dark_mode_default = "system"      # "light" | "dark" | "system"
crawlable = false
rate_limit_rps = 5                # page views per second per address
rate_limit_burst = 20
query_concurrency = 8             # concurrent page renders
handle_cache_ttl = "1h"           # in memory; the stored copy refills it
handle_warming_enabled = true     # verify handles of shown accounts in the background
handle_rps = 20                   # handle checks per second, whole instance; 1-200
handle_pass_rps = 0               # background checks of every account, per second; 0 = off, at most 200
lodestar_sync_rps = 1             # with backfill.lodestar_url: handle sync requests per second, 1,000 accounts each; 0 = off
excluded_dids = []                # at most 10,000
self_optout = true                # account holders may sign in at /account to withhold their own pages
```

`self_optout` is not on the Public UI form; change it in the config
editor or in `config.toml`.

`handle_warming_enabled` and `record_viewer_url` also apply to the admin
lookup and history pages, whether or not the public UI is on. There a
signed-in admin additionally gets profile cards on account links, and
the removed-records tables have a "First seen" column (when Farsight
first stored the record).

Search shares the lookup rate (`rate_limit.ui_lookup_rps`, 1 per second
per address). Cards have their own: 2 per second per address, and
`card_rps` / `card_burst` for the whole instance. Each card makes
Farsight send at most three requests (the PLC directory, the handle's
host, the account's server); these are not counted in
`backfill.plc_rps`, so lower one of the two if your PLC source has a
tight limit. With the budget used up, cards show the DID only. A PLC
mirror must serve `/{did}/log/audit` for cards to show a creation date.
With a lodestar instance a card is one request to it plus the
account's server, and the PLC directory and the handle's host are
asked only when lodestar cannot answer.
