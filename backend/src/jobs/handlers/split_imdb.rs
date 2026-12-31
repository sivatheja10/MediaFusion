//! `split_multi_imdb_media` (local patch).
//!
//! Older over-eager title merges (`store_media` → fuzzy title match →
//! `upsert_external_ids`) left media rows owning several IMDb ids, e.g.
//! "Fear the Walking Dead" also owning The Walking Dead and TWD: Dead City.
//! Stremio looks streams up by IMDb id, so every one of those ids returned the
//! same mixed stream list.
//!
//! For each polluted row this job:
//!   1. fetches canonical metadata (TMDB `find`, Cinemeta fallback) for every
//!      IMDb id on the row;
//!   2. picks the *keeper* — the one id whose canonical title strictly matches
//!      the row's title/year. None or several → the row is skipped;
//!   3. assigns each stream by parsing its release name and requiring a strict
//!      title(+year) match against exactly one id. Only streams that match one
//!      non-keeper id (and not the keeper) move; everything else stays;
//!   4. in one transaction (row locked `FOR UPDATE`): moves each non-keeper
//!      IMDb id onto a new media row (or a reusable exact-title stub), moves the
//!      matched stream/file links and aliases, and refreshes counters.
//!
//! Non-keeper ids whose metadata cannot be fetched (or that are indistinct
//! from the keeper) are left on the row, unless `prune` is set and the keeper
//! is well established (TMDB-anchored or ≥ `KEEPER_MIN_VOTES` votes): then
//! they are copied into `split_pruned_imdb_link` and removed from the row, so
//! the row ends with exactly one IMDb id (upstream 6.3.0's `uq_media_imdb`
//! migration otherwise strips *every* IMDb id from a row that still has two).
//!
//! Rows that also carry other provider ids are only examined with
//! `include_linked`; a TMDB id on the row then decides the keeper outright.
//!
//! Dry-run by default: `mediafusion-worker --run-job split_multi_imdb_media`.

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use futures::future::join_all;
use serde::Deserialize;
use tracing::{info, warn};

use crate::db::{MediaType, NormalizedMetadata};
use crate::jobs::{
    error::JobError,
    handler::{JobCtx, JobHandler},
};
use crate::scrapers::media_resolve::{norm_title, strict_title_match};

use super::coverage::strip_site_prefix;

pub struct SplitMultiImdbMedia;

#[derive(Debug, Deserialize)]
pub struct SplitArgs {
    /// Polluted rows to examine per run.
    #[serde(default = "d_limit")]
    pub limit: i64,
    /// Log what would change without writing anything.
    #[serde(default = "d_true")]
    pub dry_run: bool,
    /// Only rows with at least this many streams (rows are taken in
    /// descending `total_streams` order either way).
    #[serde(default)]
    pub min_streams: i32,
    /// Also examine rows that carry non-IMDb provider ids (tmdb/tvdb, anime ids).
    #[serde(default)]
    pub include_linked: bool,
    /// Remove leftover non-keeper ids (unfetchable / indistinct) from rows whose
    /// keeper is well established; they are kept in `split_pruned_imdb_link`.
    #[serde(default)]
    pub prune: bool,
}
fn d_limit() -> i64 {
    200
}
fn d_true() -> bool {
    true
}

// ─── pure decision logic ────────────────────────────────────────────────────

/// Canonical identity of one IMDb id.
#[derive(Debug, Clone)]
pub struct Canon {
    pub imdb: String,
    pub title: String,
    pub year: Option<i32>,
    /// Popularity signal: the largest rating vote count we were given.
    pub votes: i64,
    /// Series only: last air year (`None` = still running or unknown).
    pub end_year: Option<i32>,
    /// TMDB id the metadata lookup mapped this IMDb id to.
    pub tmdb: Option<String>,
}

/// Series release names often carry the season's air year, not the show's
/// start year (`Modern Family S06E03 2014`). A stream whose title is the
/// keeper's and whose year falls inside the keeper's run stays with it.
pub fn stays_with_series_keeper(keeper: &Canon, title: Option<&str>, year: Option<i32>) -> bool {
    let (Some(title), Some(year)) = (title, year) else {
        return false;
    };
    if !strict_title_match(title, None, &keeper.title, None) {
        return false;
    }
    let start = keeper.year.unwrap_or(i32::MIN);
    let end = keeper.end_year.unwrap_or(i32::MAX);
    year >= start - 1 && year <= end
}

#[derive(Debug, PartialEq, Eq)]
pub enum Keeper {
    One(usize),
    NoMatch,
    Ambiguous,
}

/// A clear popularity winner needs this many votes and this lead over the runner-up.
const KEEPER_MIN_VOTES: i64 = 100;
const KEEPER_LEAD: i64 = 3;

/// Which id keeps the row (and every stream a release name can't attribute).
///
/// Series: among ids whose title matches the row (year ignored), the clearly
/// most popular one. A polluted series row often carries the year of an
/// obscure same-name title (a 1977 TV film, a foreign remake), while year-less
/// episode names (`Supernatural S05E03`) belong to the popular show. No clear
/// winner → ambiguous, skip.
///
/// Movies: the one id whose title and year match the row (film rows and
/// release names carry reliable years).
pub fn pick_keeper_for(
    row_title: &str,
    row_year: Option<i32>,
    is_series: bool,
    canons: &[Canon],
) -> Keeper {
    pick_keeper_anchored(row_title, row_year, is_series, &[], canons)
}

/// [`pick_keeper_for`], but a TMDB id already on the row decides first: the one
/// IMDb id that maps to it is the row's identity, whatever the titles say.
pub fn pick_keeper_anchored(
    row_title: &str,
    row_year: Option<i32>,
    is_series: bool,
    row_tmdb: &[String],
    canons: &[Canon],
) -> Keeper {
    if !row_tmdb.is_empty() {
        let hits: Vec<usize> = canons
            .iter()
            .enumerate()
            .filter(|(_, c)| c.tmdb.as_ref().is_some_and(|t| row_tmdb.contains(t)))
            .map(|(i, _)| i)
            .collect();
        if let [i] = hits.as_slice() {
            return Keeper::One(*i);
        }
    }
    if !is_series {
        return pick_keeper(row_title, row_year, canons);
    }
    let mut same: Vec<usize> = canons
        .iter()
        .enumerate()
        .filter(|(_, c)| strict_title_match(row_title, None, &c.title, None))
        .map(|(i, _)| i)
        .collect();
    match same.len() {
        0 => return Keeper::NoMatch,
        1 => return Keeper::One(same[0]),
        _ => {}
    }
    same.sort_by_key(|&i| std::cmp::Reverse(canons[i].votes));
    let (top, second) = (canons[same[0]].votes, canons[same[1]].votes);
    if top >= KEEPER_MIN_VOTES && top >= KEEPER_LEAD * second.max(1) {
        return Keeper::One(same[0]);
    }
    // Two well-known same-name shows (One Piece anime vs live action): the
    // most-voted one wins only if the row's own year is also its start year.
    // The year alone is not trusted (see Supernatural 1977 above).
    let lead = &canons[same[0]];
    if top >= KEEPER_MIN_VOTES && top > second && row_year.is_some() && lead.year == row_year {
        Keeper::One(same[0])
    } else {
        Keeper::Ambiguous
    }
}

/// The one canonical entry whose title (and year, when both known) strictly
/// matches the row. Zero or several matches mean we cannot tell.
pub fn pick_keeper(row_title: &str, row_year: Option<i32>, canons: &[Canon]) -> Keeper {
    let hits: Vec<usize> = canons
        .iter()
        .enumerate()
        .filter(|(_, c)| strict_title_match(row_title, row_year, &c.title, c.year))
        .map(|(i, _)| i)
        .collect();
    match hits.as_slice() {
        [i] => Keeper::One(*i),
        [] => Keeper::NoMatch,
        _ => Keeper::Ambiguous,
    }
}

/// True when no release name could tell `a` from `b` (same normalised title,
/// years unknown or within 1).
pub fn indistinct(a: &Canon, b: &Canon) -> bool {
    strict_title_match(&a.title, a.year, &b.title, b.year)
        || strict_title_match(&b.title, b.year, &a.title, a.year)
}

/// Non-keeper entries that can be split off: distinguishable from the keeper.
pub fn movable_targets(keeper: usize, canons: &[Canon]) -> Vec<usize> {
    (0..canons.len())
        .filter(|&i| i != keeper && !indistinct(&canons[keeper], &canons[i]))
        .collect()
}

/// Parse a stream/release name into (title, year).
pub fn parse_release(name: &str) -> (Option<String>, Option<i32>) {
    let p = crate::parser::parse_title(strip_site_prefix(name));
    (p.title.filter(|t| !norm_title(t).is_empty()), p.year)
}

/// Index of the single canonical entry the release strictly matches, if any.
/// A release matching several entries (e.g. a year-less "Superman" when the
/// row has several Superman films) is ambiguous → `None`.
pub fn assign_release(title: Option<&str>, year: Option<i32>, canons: &[Canon]) -> Option<usize> {
    let title = title?;
    let mut hit = None;
    for (i, c) in canons.iter().enumerate() {
        if strict_title_match(title, year, &c.title, c.year) {
            if hit.is_some() {
                return None;
            }
            hit = Some(i);
        }
    }
    hit
}

/// Should an alias on the polluted row follow `target` to its new row?
/// Only when it is exactly the target's title and not the keeper's/row's.
pub fn aka_follows(aka: &str, target: &Canon, keeper: &Canon, row_title: &str) -> bool {
    let a = norm_title(aka);
    !a.is_empty()
        && a == norm_title(&target.title)
        && a != norm_title(&keeper.title)
        && a != norm_title(row_title)
}

// ─── job ────────────────────────────────────────────────────────────────────

#[derive(Default)]
struct Totals {
    split_rows: usize,
    moved_streams: usize,
    detached_ids: usize,
    pruned_ids: usize,
    skipped: BTreeMap<&'static str, usize>,
}
impl Totals {
    fn skip(&mut self, reason: &'static str) {
        *self.skipped.entry(reason).or_default() += 1;
    }
}

struct Target {
    canon_idx: usize,
    meta: NormalizedMetadata,
    streams: Vec<i32>,
    akas: Vec<i32>,
    reuse_stub: Option<i32>,
}

#[async_trait]
impl JobHandler for SplitMultiImdbMedia {
    const QUEUE: &'static str = "split_multi_imdb_media";
    const CONCURRENCY: usize = 1;
    const MAX_ATTEMPTS: i32 = 1;
    type Args = SplitArgs;

    async fn run(&self, args: Self::Args, ctx: JobCtx) -> Result<(), JobError> {
        let pool = &ctx.state.pool;
        // Rows with >1 IMDb id; rows that also carry other provider ids only
        // with `include_linked` (a TMDB id then anchors the keeper).
        let rows: Vec<(i32, String, Option<i32>, bool)> = sqlx::query_as(
            "SELECT m.id, m.title, m.year, m.type::text = 'SERIES' FROM media m \
             WHERE m.id IN (SELECT media_id FROM media_external_id WHERE provider = 'imdb' \
                            GROUP BY media_id HAVING COUNT(*) > 1) \
               AND m.type::text IN ('MOVIE', 'SERIES') \
               AND COALESCE(m.is_user_created, false) = false \
               AND COALESCE(m.total_streams, 0) >= $1 \
               AND ($3 OR NOT EXISTS (SELECT 1 FROM media_external_id e \
                               WHERE e.media_id = m.id AND e.provider <> 'imdb')) \
             ORDER BY COALESCE(m.total_streams, 0) DESC, m.id LIMIT $2",
        )
        .bind(args.min_streams)
        .bind(args.limit)
        .bind(args.include_linked)
        .fetch_all(pool)
        .await?;
        info!(
            "split_multi_imdb_media: {} polluted rows (dry_run={}, min_streams={}, \
             include_linked={}, prune={})",
            rows.len(),
            args.dry_run,
            args.min_streams,
            args.include_linked,
            args.prune
        );

        let mut t = Totals::default();
        for (i, (media_id, title, year, is_series)) in rows.iter().enumerate() {
            if ctx.is_cancelled() {
                return Err(JobError::Cancelled);
            }
            match split_row(&ctx, *media_id, title, *year, *is_series, &args).await {
                Ok(Outcome::Split {
                    moved,
                    detached,
                    pruned,
                }) => {
                    t.split_rows += 1;
                    t.moved_streams += moved;
                    t.detached_ids += detached;
                    t.pruned_ids += pruned;
                }
                Ok(Outcome::Skipped(reason)) => {
                    info!(
                        "split_multi_imdb_media: skip media {media_id} '{title}' ({year:?}): {reason}"
                    );
                    t.skip(reason);
                }
                Err(e) => {
                    warn!("split_multi_imdb_media: media {media_id} '{title}': {e}");
                    t.skip("db_error");
                }
            }
            if (i + 1) % 50 == 0 {
                info!(
                    "split_multi_imdb_media: {} done — split {}, moved {}, skipped {}",
                    i + 1,
                    t.split_rows,
                    t.moved_streams,
                    t.skipped.values().sum::<usize>()
                );
            }
        }
        let reasons = t
            .skipped
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ");
        info!(
            "split_multi_imdb_media: finished{} — split {} rows, moved {} streams, detached {} ids, \
             pruned {} ids, skipped {} ({reasons})",
            if args.dry_run { " (dry run)" } else { "" },
            t.split_rows,
            t.moved_streams,
            t.detached_ids,
            t.pruned_ids,
            t.skipped.values().sum::<usize>()
        );
        Ok(())
    }
}

enum Outcome {
    Split {
        moved: usize,
        detached: usize,
        pruned: usize,
    },
    Skipped(&'static str),
}

async fn split_row(
    ctx: &JobCtx,
    media_id: i32,
    row_title: &str,
    row_year: Option<i32>,
    is_series: bool,
    args: &SplitArgs,
) -> Result<Outcome, sqlx::Error> {
    let dry_run = args.dry_run;
    let pool = &ctx.state.pool;
    let cfg = &ctx.state.config;
    let media_type = if is_series {
        MediaType::Series
    } else {
        MediaType::Movie
    };

    let imdb_ids: Vec<String> = sqlx::query_scalar(
        "SELECT external_id FROM media_external_id \
         WHERE media_id = $1 AND provider = 'imdb' ORDER BY external_id",
    )
    .bind(media_id)
    .fetch_all(pool)
    .await?;
    if imdb_ids.len() < 2 {
        return Ok(Outcome::Skipped("already_clean"));
    }
    let row_tmdb: Vec<String> = sqlx::query_scalar(
        "SELECT external_id FROM media_external_id WHERE media_id = $1 AND provider = 'tmdb'",
    )
    .bind(media_id)
    .fetch_all(pool)
    .await?;

    // 1. Canonical metadata per id (same media type as the row only).
    let fctx = crate::scrapers::metadata::FetchCtx::with_tmdb_tvdb(
        cfg.tmdb_api_key.as_deref(),
        None,
        true,
    );
    let fetched = join_all(imdb_ids.iter().map(|iid| {
        crate::scrapers::metadata::fetch_normalized(&ctx.state.http, &fctx, "imdb", iid, is_series)
    }))
    .await;
    let mut canons: Vec<Canon> = Vec::new();
    let mut metas: Vec<NormalizedMetadata> = Vec::new();
    for (iid, meta) in imdb_ids.iter().zip(fetched) {
        let Some(mut meta) = meta else { continue };
        if meta.adult || meta.title.trim().is_empty() || meta.media_type != media_type {
            continue;
        }
        // Make sure the row we may create carries exactly this IMDb id.
        meta.external_ids
            .retain(|(p, v)| p != "imdb" || v.eq_ignore_ascii_case(iid));
        if meta.external_id("imdb").is_none() {
            meta.external_ids.push(("imdb".to_string(), iid.clone()));
        }
        let votes = meta
            .ratings
            .iter()
            .filter_map(|r| r.vote_count)
            .max()
            .unwrap_or(0) as i64;
        let end_year = meta
            .end_date
            .as_deref()
            .and_then(|d| d.get(..4))
            .and_then(|y| y.parse().ok());
        canons.push(Canon {
            imdb: iid.clone(),
            title: meta.title.clone(),
            year: meta.year,
            votes,
            end_year,
            tmdb: meta.external_id("tmdb").map(str::to_string),
        });
        metas.push(meta);
    }
    let unfetched = imdb_ids.len() - canons.len();

    // 2. Keeper.
    let keeper = match pick_keeper_anchored(row_title, row_year, is_series, &row_tmdb, &canons) {
        Keeper::One(k) => k,
        Keeper::NoMatch if canons.is_empty() => {
            return Ok(Outcome::Skipped("metadata_unavailable"));
        }
        Keeper::NoMatch => return Ok(Outcome::Skipped("no_keeper")),
        Keeper::Ambiguous => return Ok(Outcome::Skipped("ambiguous_keeper")),
    };
    let movable = movable_targets(keeper, &canons);
    // Leftovers: ids we could not fetch, or could not tell from the keeper.
    let anchored = canons[keeper]
        .tmdb
        .as_ref()
        .is_some_and(|t| row_tmdb.contains(t));
    let established = anchored || canons[keeper].votes >= KEEPER_MIN_VOTES;
    let prunable: Vec<String> = if args.prune && established {
        imdb_ids
            .iter()
            .filter(|iid| {
                *iid != &canons[keeper].imdb && !movable.iter().any(|&m| &canons[m].imdb == *iid)
            })
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    if movable.is_empty() && prunable.is_empty() {
        return Ok(Outcome::Skipped(if args.prune && !established {
            "keeper_not_established"
        } else {
            "nothing_distinct"
        }));
    }

    // 3. Stream assignment.
    let streams: Vec<(i32, String)> = sqlx::query_as(
        "SELECT s.id, s.name FROM stream s WHERE s.id IN ( \
             SELECT stream_id FROM stream_media_link WHERE media_id = $1 \
             UNION SELECT sf.stream_id FROM file_media_link f \
                   JOIN stream_file sf ON sf.id = f.file_id WHERE f.media_id = $1)",
    )
    .bind(media_id)
    .fetch_all(pool)
    .await?;
    let mut per_target: HashMap<usize, Vec<i32>> = HashMap::new();
    let mut staying = 0usize;
    for (sid, name) in &streams {
        let (pt, py) = parse_release(name);
        if is_series && stays_with_series_keeper(&canons[keeper], pt.as_deref(), py) {
            staying += 1;
            continue;
        }
        match assign_release(pt.as_deref(), py, &canons) {
            Some(idx) if movable.contains(&idx) => per_target.entry(idx).or_default().push(*sid),
            _ => staying += 1,
        }
    }

    let akas: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, title FROM aka_title WHERE media_id = $1")
            .bind(media_id)
            .fetch_all(pool)
            .await?;

    let mut targets: Vec<Target> = Vec::new();
    for &idx in &movable {
        let c = &canons[idx];
        // Reuse an existing stub only on an exact title + year + type hit.
        let reuse_stub = match c.year {
            Some(y) => {
                let stubs: Vec<(i32, String)> = sqlx::query_as(
                    "SELECT m.id, m.title FROM media m WHERE LOWER(m.title) = LOWER($1) \
                     AND m.type = $2 AND m.year = $3 AND m.id <> $4 \
                     AND NOT EXISTS (SELECT 1 FROM media_external_id e WHERE e.media_id = m.id) \
                     LIMIT 2",
                )
                .bind(&c.title)
                .bind(media_type)
                .bind(y)
                .bind(media_id)
                .fetch_all(pool)
                .await?;
                match stubs.as_slice() {
                    [(id, t)] if norm_title(t) == norm_title(&c.title) => Some(*id),
                    _ => None,
                }
            }
            None => None,
        };
        targets.push(Target {
            canon_idx: idx,
            meta: metas[idx].clone(),
            streams: per_target.remove(&idx).unwrap_or_default(),
            akas: akas
                .iter()
                .filter(|(_, a)| aka_follows(a, c, &canons[keeper], row_title))
                .map(|(id, _)| *id)
                .collect(),
            reuse_stub,
        });
    }

    let moved: usize = targets.iter().map(|t| t.streams.len()).sum();
    let summary = targets
        .iter()
        .map(|t| {
            let c = &canons[t.canon_idx];
            format!(
                "{} '{}' ({:?}) ← {} streams{}",
                c.imdb,
                c.title,
                c.year,
                t.streams.len(),
                t.reuse_stub
                    .map(|s| format!(" [reuse stub {s}]"))
                    .unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let k = &canons[keeper];
    let pruned_note = if prunable.is_empty() {
        String::new()
    } else {
        format!("; prune {}", prunable.join(","))
    };
    if dry_run {
        info!(
            "split_multi_imdb_media: would split media {media_id} '{row_title}' ({row_year:?}) \
             keeper {} '{}' ({:?}{}, {} votes): {summary}; {staying} streams stay; \
             {unfetched} ids unfetched{pruned_note}",
            k.imdb,
            k.title,
            k.year,
            if anchored { ", tmdb-anchored" } else { "" },
            k.votes
        );
        return Ok(Outcome::Split {
            moved,
            detached: targets.len(),
            pruned: prunable.len(),
        });
    }

    // 4. Apply atomically.
    let mut tx = pool.begin().await?;
    let locked: Option<(String, Option<i32>)> =
        sqlx::query_as("SELECT title, year FROM media WHERE id = $1 FOR UPDATE")
            .bind(media_id)
            .fetch_optional(&mut *tx)
            .await?;
    match locked {
        Some((t, y)) if t == row_title && y == row_year => {}
        _ => {
            tx.rollback().await?;
            return Ok(Outcome::Skipped("row_changed"));
        }
    }
    // The row now stands for the keeper: take its year (a polluted row often
    // carried the year of an obscure same-name title).
    let keeper_year = canons[keeper].year;
    if keeper_year.is_some() && keeper_year != row_year {
        sqlx::query("UPDATE media SET year = $2, updated_at = NOW() WHERE id = $1")
            .bind(media_id)
            .bind(keeper_year)
            .execute(&mut *tx)
            .await?;
    }
    let mut created: Vec<(i32, NormalizedMetadata)> = Vec::new();
    // Refresh the row's own metadata (poster, overview…) from the keeper when
    // it was standing in for a different same-name title.
    if keeper_year.is_some() && keeper_year != row_year {
        created.push((media_id, metas[keeper].clone()));
    }
    let (mut moved, mut detached) = (0usize, 0usize);
    for t in &targets {
        let c = &canons[t.canon_idx];
        let target_id = match t.reuse_stub {
            Some(stub) => {
                let still_stub: Option<i32> = sqlx::query_scalar(
                    "SELECT id FROM media m WHERE id = $1 AND NOT EXISTS \
                     (SELECT 1 FROM media_external_id e WHERE e.media_id = m.id) FOR UPDATE",
                )
                .bind(stub)
                .fetch_optional(&mut *tx)
                .await?;
                match still_stub {
                    Some(id) => id,
                    None => insert_media(&mut tx, &t.meta).await?,
                }
            }
            None => insert_media(&mut tx, &t.meta).await?,
        };
        // The IMDb id must still be on the polluted row; claim it.
        let claimed = sqlx::query(
            "UPDATE media_external_id SET media_id = $3, updated_at = NOW() \
             WHERE provider = 'imdb' AND external_id = $1 AND media_id = $2",
        )
        .bind(&c.imdb)
        .bind(media_id)
        .bind(target_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if claimed != 1 {
            tx.rollback().await?;
            return Ok(Outcome::Skipped("ids_changed"));
        }
        detached += 1;
        if !t.streams.is_empty() {
            move_streams(&mut tx, &t.streams, media_id, target_id).await?;
            moved += t.streams.len();
        }
        if !t.akas.is_empty() {
            sqlx::query(
                "UPDATE aka_title a SET media_id = $3 WHERE a.id = ANY($1) AND a.media_id = $2 \
                 AND NOT EXISTS (SELECT 1 FROM aka_title x WHERE x.media_id = $3 AND x.title = a.title)",
            )
            .bind(&t.akas)
            .bind(media_id)
            .bind(target_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM aka_title WHERE id = ANY($1) AND media_id = $2")
                .bind(&t.akas)
                .bind(media_id)
                .execute(&mut *tx)
                .await?;
        }
        refresh_counters(&mut tx, target_id).await?;
        created.push((target_id, t.meta.clone()));
    }
    for iid in &prunable {
        sqlx::query(
            "INSERT INTO split_pruned_imdb_link (media_id, external_id, keeper_imdb, created_at) \
             SELECT media_id, external_id, $3, created_at FROM media_external_id \
             WHERE provider = 'imdb' AND external_id = $1 AND media_id = $2",
        )
        .bind(iid)
        .bind(media_id)
        .bind(&k.imdb)
        .execute(&mut *tx)
        .await?;
        let removed = sqlx::query(
            "DELETE FROM media_external_id WHERE provider = 'imdb' AND external_id = $1 AND media_id = $2",
        )
        .bind(iid)
        .bind(media_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if removed != 1 {
            tx.rollback().await?;
            return Ok(Outcome::Skipped("ids_changed"));
        }
    }
    refresh_counters(&mut tx, media_id).await?;
    tx.commit().await?;
    info!(
        "split_multi_imdb_media: split media {media_id} '{row_title}' ({row_year:?}) keeper {}: \
         {summary}; {staying} streams stay{pruned_note}",
        k.imdb
    );

    // Enrich the split-off rows (genres, images, seasons…) outside the
    // transaction; `existing_media_id` bypasses title re-resolution so this
    // cannot merge them back into another row.
    for (id, meta) in created {
        if let Err(e) = crate::db::store_media(
            pool,
            &meta,
            crate::db::StoreMediaOpts {
                existing_media_id: Some(crate::db::MediaId(id)),
                ..Default::default()
            },
        )
        .await
        {
            warn!("split_multi_imdb_media: enriching media {id}: {e}");
        }
    }
    Ok(Outcome::Split {
        moved,
        detached,
        pruned: prunable.len(),
    })
}

async fn insert_media(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    meta: &NormalizedMetadata,
) -> Result<i32, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO media (type, title, original_title, year, adult, is_user_created, is_public, \
                            nudity_status, is_blocked, total_streams, created_at) \
         VALUES ($1, $2, $3, $4, false, false, true, 'UNKNOWN'::nuditystatus, false, 0, NOW()) \
         RETURNING id",
    )
    .bind(meta.media_type)
    .bind(&meta.title)
    .bind(&meta.original_title)
    .bind(meta.year)
    .fetch_one(&mut **tx)
    .await
}

async fn move_streams(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    stream_ids: &[i32],
    from: i32,
    to: i32,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE stream_media_link s SET media_id = $3 WHERE s.stream_id = ANY($1) AND s.media_id = $2 \
         AND NOT EXISTS (SELECT 1 FROM stream_media_link x WHERE x.stream_id = s.stream_id AND x.media_id = $3)",
    )
    .bind(stream_ids)
    .bind(from)
    .bind(to)
    .execute(&mut **tx)
    .await?;
    sqlx::query("DELETE FROM stream_media_link WHERE stream_id = ANY($1) AND media_id = $2")
        .bind(stream_ids)
        .bind(from)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "UPDATE file_media_link f SET media_id = $3, updated_at = NOW() WHERE f.media_id = $2 \
         AND f.file_id IN (SELECT id FROM stream_file WHERE stream_id = ANY($1)) AND NOT EXISTS \
         (SELECT 1 FROM file_media_link x WHERE x.media_id = $3 AND x.file_id = f.file_id \
          AND x.season_number IS NOT DISTINCT FROM f.season_number \
          AND x.episode_number IS NOT DISTINCT FROM f.episode_number)",
    )
    .bind(stream_ids)
    .bind(from)
    .bind(to)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "DELETE FROM file_media_link WHERE media_id = $2 \
         AND file_id IN (SELECT id FROM stream_file WHERE stream_id = ANY($1))",
    )
    .bind(stream_ids)
    .bind(from)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn refresh_counters(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    media_id: i32,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE media SET total_streams = (SELECT COUNT(*) FROM stream_media_link WHERE media_id = $1), \
         last_stream_added = (SELECT MAX(created_at) FROM stream_media_link WHERE media_id = $1), \
         updated_at = NOW() WHERE id = $1",
    )
    .bind(media_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(imdb: &str, title: &str, year: Option<i32>) -> Canon {
        Canon {
            imdb: imdb.into(),
            title: title.into(),
            year,
            votes: 0,
            end_year: None,
            tmdb: None,
        }
    }

    #[test]
    fn series_air_year_streams_stay_with_the_keeper() {
        let keeper = Canon {
            end_year: Some(2020),
            ..v("tt1442437", "Modern Family", Some(2009), 500000)
        };
        assert!(stays_with_series_keeper(
            &keeper,
            Some("Modern Family"),
            Some(2014)
        ));
        assert!(!stays_with_series_keeper(
            &keeper,
            Some("Modern Family"),
            Some(2024)
        ));
        assert!(!stays_with_series_keeper(
            &keeper,
            Some("Modern Family"),
            None
        ));
        let who = Canon {
            end_year: Some(2022),
            ..v("tt0436992", "Doctor Who", Some(2005), 300000)
        };
        // Classic-era release names still go to the 1963 show.
        assert!(!stays_with_series_keeper(
            &who,
            Some("Doctor Who"),
            Some(1963)
        ));
        // Still running (no end year): everything from its start stays.
        let running = v("tt1", "Survivor", Some(2000), 1000);
        assert!(stays_with_series_keeper(
            &running,
            Some("Survivor"),
            Some(2023)
        ));
        // A different title never stays because of the year.
        assert!(!stays_with_series_keeper(
            &who,
            Some("Doctor Who Confidential"),
            Some(2010)
        ));
    }

    fn v(imdb: &str, title: &str, year: Option<i32>, votes: i64) -> Canon {
        Canon {
            votes,
            ..c(imdb, title, year)
        }
    }

    #[test]
    fn series_keeper_is_the_clearly_popular_same_title_show() {
        // Row carries the 1977 TV film's year; episodes belong to the 2005 show.
        let sn = vec![
            v("tt0396375", "Supernatural", Some(1977), 40),
            v("tt0460681", "Supernatural", Some(2005), 6000),
        ];
        assert_eq!(
            pick_keeper_for("Supernatural", Some(1977), true, &sn),
            Keeper::One(1)
        );
        let office = vec![
            v("tt0112108", "The Office", Some(1995), 50),
            v("tt0290978", "The Office", Some(2001), 1200),
            v("tt0386676", "The Office", Some(2005), 4500),
        ];
        assert_eq!(
            pick_keeper_for("The Office", Some(1995), true, &office),
            Keeper::One(2)
        );
    }

    #[test]
    fn series_keeper_needs_a_clear_lead() {
        let ghosts = vec![
            v("tt8594324", "Ghosts", Some(2019), 900),
            v("tt11379026", "Ghosts", Some(2021), 1500),
        ];
        assert_eq!(
            pick_keeper_for("Ghosts", Some(2019), true, &ghosts),
            Keeper::Ambiguous
        );
        let unknown = vec![
            v("tt1", "Evil", Some(2019), 0),
            v("tt2", "Evil", Some(2003), 0),
        ];
        assert_eq!(
            pick_keeper_for("Evil", None, true, &unknown),
            Keeper::Ambiguous
        );
        // A single same-title id still wins without votes (Fear the Walking Dead).
        let cs = walking_dead();
        assert_eq!(
            pick_keeper_for("Fear the Walking Dead", None, true, &cs),
            Keeper::One(2)
        );
    }

    #[test]
    fn row_tmdb_id_anchors_the_keeper() {
        let mut cs = vec![
            v("tt0120338", "Titanic", Some(1997), 26000),
            v("tt0046435", "Titanic", Some(1953), 300),
        ];
        cs[0].tmdb = Some("597".into());
        cs[1].tmdb = Some("16535".into());
        // The row's year says 1953, but its TMDB id is the 1997 film.
        assert_eq!(
            pick_keeper_anchored("Titanic", Some(1953), false, &["597".into()], &cs),
            Keeper::One(0)
        );
        // An unknown TMDB id falls back to the title/year rule.
        assert_eq!(
            pick_keeper_anchored("Titanic", Some(1953), false, &["1".into()], &cs),
            Keeper::One(1)
        );
    }

    #[test]
    fn popular_same_name_shows_break_ties_on_the_row_year() {
        let op = vec![
            v("tt0388629", "One Piece", Some(1999), 2500),
            v("tt11737520", "One Piece", Some(2023), 1400),
        ];
        assert_eq!(
            pick_keeper_for("ONE PIECE", Some(1999), true, &op),
            Keeper::One(0)
        );
        // The year must belong to the most-voted show, else still ambiguous.
        assert_eq!(
            pick_keeper_for("ONE PIECE", Some(2023), true, &op),
            Keeper::Ambiguous
        );
        assert_eq!(
            pick_keeper_for("ONE PIECE", None, true, &op),
            Keeper::Ambiguous
        );
    }

    #[test]
    fn movie_keeper_keeps_the_year_rule() {
        let superman = vec![
            v("tt5950044", "Superman", Some(2025), 300),
            v("tt0078346", "Superman", Some(1978), 3000),
        ];
        assert_eq!(
            pick_keeper_for("Superman", Some(2025), false, &superman),
            Keeper::One(0)
        );
    }

    fn walking_dead() -> Vec<Canon> {
        vec![
            c("tt18546730", "The Walking Dead: Dead City", Some(2023)),
            c("tt1520211", "The Walking Dead", Some(2010)),
            c("tt3743822", "Fear the Walking Dead", Some(2015)),
        ]
    }

    fn assign(name: &str, canons: &[Canon]) -> Option<String> {
        let (t, y) = parse_release(name);
        assign_release(t.as_deref(), y, canons).map(|i| canons[i].imdb.clone())
    }

    #[test]
    fn keeper_is_the_strict_title_match() {
        let cs = walking_dead();
        assert_eq!(
            pick_keeper("Fear the Walking Dead", None, &cs),
            Keeper::One(2)
        );

        let first48 = vec![
            c("tt0423652", "The First 48", Some(2004)),
            c("tt13423730", "The First 48: Missing Persons", Some(2020)),
            c("tt1996507", "After the First 48", Some(2010)),
        ];
        assert_eq!(
            pick_keeper("After the First 48", None, &first48),
            Keeper::One(2)
        );
    }

    #[test]
    fn keeper_uses_year_for_remakes() {
        let superman = vec![
            c("tt5950044", "Superman", Some(2025)),
            c("tt0078346", "Superman", Some(1978)),
            c("tt0040852", "Superman", Some(1948)),
        ];
        assert_eq!(
            pick_keeper("Superman", Some(2025), &superman),
            Keeper::One(0)
        );
        // Without a row year every Superman matches → cannot tell.
        assert_eq!(pick_keeper("Superman", None, &superman), Keeper::Ambiguous);
    }

    #[test]
    fn keeper_skips_when_unclear() {
        let bad_day = vec![
            c("tt35624227", "Bad Day", Some(2026)),
            c("tt37593192", "Bad Day", Some(2026)),
            c("tt0878649", "Bad Day", Some(2008)),
        ];
        assert_eq!(
            pick_keeper("Bad Day", Some(2026), &bad_day),
            Keeper::Ambiguous
        );
        let cs = walking_dead();
        assert_eq!(pick_keeper("Something Else", None, &cs), Keeper::NoMatch);
    }

    #[test]
    fn movable_excludes_indistinct_ids() {
        let cs = vec![
            c("tt1", "Magnet", Some(2018)),
            c("tt2", "Magnet", Some(2019)), // within a year: unsplittable
            c("tt3", "Magnet", Some(2004)),
        ];
        assert_eq!(movable_targets(0, &cs), vec![2]);
        let cs = vec![c("tt1", "Magnet", Some(2018)), c("tt2", "Magnet", None)];
        assert!(movable_targets(0, &cs).is_empty());
        assert_eq!(movable_targets(2, &walking_dead()), vec![0, 1]);
    }

    #[test]
    fn walking_dead_streams_go_to_their_show() {
        let cs = walking_dead();
        let twd = Some("tt1520211".to_string());
        let ftwd = Some("tt3743822".to_string());
        let city = Some("tt18546730".to_string());
        assert_eq!(
            assign("The.Walking.Dead.S08E11.1080p.WEB.H264-DEFLATE.mkv", &cs),
            twd
        );
        assert_eq!(
            assign(
                "The.Walking.Dead.2010.S11E01.Ger.Eng.DL.EAC3.1080p.AMZN.WEB.H265-ZeroTwo.mkv",
                &cs
            ),
            twd
        );
        assert_eq!(
            assign(
                "The Walking Dead S04E11 Claimed 1080p DSNP WEB-DL DDP5 1 H 264-FLUX.mkv",
                &cs
            ),
            twd
        );
        assert_eq!(
            assign("The Walking Dead Dead City S03E07 720p WEB H264-JFF", &cs),
            city
        );
        assert_eq!(
            assign(
                "The.Walking.Dead.Dead.City.S02.1080p.AMZN.WEB-DL.DDP5.1.H.264.DUAL-C76",
                &cs
            ),
            city
        );
        assert_eq!(
            assign(
                "Fear.the.Walking.Dead.S04E09.People.Like.Us.1080p.AMZN.WEB-DL.DDP5.1.H.264-INFLATE.mkv",
                &cs
            ),
            ftwd
        );
        assert_eq!(
            assign("Fear the Walking Dead S01E03  2015 HDTV x264 - BATV", &cs),
            ftwd
        );
    }

    #[test]
    fn remake_streams_need_a_year() {
        let cs = vec![
            c("tt5950044", "Superman", Some(2025)),
            c("tt0078346", "Superman", Some(1978)),
        ];
        assert_eq!(
            assign(
                "Superman.1978.1080p.HMAX.WEB-DL.DDP.5.1.H.264-PiRaTeS.mkv",
                &cs
            )
            .as_deref(),
            Some("tt0078346")
        );
        assert_eq!(
            assign(
                "Superman.2025.MULTi.2160p.iT.WEB-DL.DV.HDR.H265.DDP5.1.Atmos-K83.mkv",
                &cs
            )
            .as_deref(),
            Some("tt5950044")
        );
        // No year → matches both → stays put.
        assert_eq!(
            assign("Superman S02e32  The Defeat Of Superman  Dvdrip  Xvid", &cs),
            None
        );
        // Year matching neither → stays put.
        assert_eq!(assign("superman.1987.india.hindi.480p-O64.mp4", &cs), None);
    }

    #[test]
    fn unrelated_or_unparseable_streams_stay() {
        let cs = walking_dead();
        assert_eq!(
            assign("Some.Other.Show.S01E01.1080p.WEB.H264-GRP", &cs),
            None
        );
        assert_eq!(assign_release(None, None, &cs), None);
    }

    #[test]
    fn aliases_follow_only_their_own_title() {
        let cs = walking_dead();
        let keeper = &cs[2];
        assert!(aka_follows(
            "The Walking Dead Dead City",
            &cs[0],
            keeper,
            "Fear the Walking Dead"
        ));
        assert!(!aka_follows(
            "The Walking Dead Dead City",
            &cs[1],
            keeper,
            "Fear the Walking Dead"
        ));
        assert!(!aka_follows(
            "Fear the Walking Dead",
            &cs[1],
            keeper,
            "Fear the Walking Dead"
        ));
    }
}
