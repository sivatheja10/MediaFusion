//! Coverage jobs (local patch).
//!
//! * `relink_stub_media` — re-resolve "stub" media rows (no external ids, so
//!   Stremio can never reach their streams) and fold them into the real row.
//! * `repair_mislinked_streams` — move streams whose release year is newer
//!   than the film they are linked to (sequels/remakes collapsed onto an older
//!   title by the pre-fix fuzzy matcher) onto the correct film.
//! * `coverage_hunt` — walk TMDB's popular lists per language (Indian
//!   languages by default), make sure each film exists with its IMDb id, and
//!   queue thin ones for background search across every enabled indexer.
//!
//! Run by hand with `mediafusion-worker --run-job <queue>`; all three also
//! have cron rows (see migration 0045).

use std::sync::LazyLock;

use async_trait::async_trait;
use regex::Regex;
use serde::Deserialize;
use tracing::{info, warn};

use crate::jobs::{
    error::JobError,
    handler::{JobCtx, JobHandler},
};
use crate::scrapers::{background_queue, media_resolve};

// ─── relink_stub_media ──────────────────────────────────────────────────────

pub struct RelinkStubMedia;

#[derive(Debug, Deserialize)]
pub struct RelinkStubArgs {
    /// Only stubs created within this many days.
    #[serde(default = "d_days")]
    pub days: i32,
    #[serde(default = "d_limit")]
    pub limit: i64,
    /// Ignore the per-stub retry throttle.
    #[serde(default = "d_true")]
    pub force: bool,
}
fn d_days() -> i32 {
    365
}
fn d_limit() -> i64 {
    6000
}
fn d_true() -> bool {
    true
}

#[async_trait]
impl JobHandler for RelinkStubMedia {
    const QUEUE: &'static str = "relink_stub_media";
    const CONCURRENCY: usize = 1;
    const MAX_ATTEMPTS: i32 = 1;
    type Args = RelinkStubArgs;

    async fn run(&self, args: Self::Args, ctx: JobCtx) -> Result<(), JobError> {
        let pool = &ctx.state.pool;
        let cfg = &ctx.state.config;
        // Stubs with the most streams first: they matter most to playback.
        let stubs: Vec<(i32, String, Option<i32>, bool)> = sqlx::query_as(
            "SELECT m.id, m.title, m.year, m.type::text = 'SERIES' FROM media m \
             WHERE NOT EXISTS (SELECT 1 FROM media_external_id e WHERE e.media_id = m.id) \
               AND m.created_at > NOW() - make_interval(days => $1) \
               AND m.type::text IN ('MOVIE', 'SERIES') \
               AND COALESCE(m.is_user_created, false) = false \
             ORDER BY COALESCE(m.total_streams, 0) DESC, m.id DESC LIMIT $2",
        )
        .bind(args.days)
        .bind(args.limit)
        .fetch_all(pool)
        .await?;
        info!("relink_stub_media: {} stub candidates", stubs.len());

        let (mut healed, mut unresolved) = (0usize, 0usize);
        for (i, (id, title, year, is_series)) in stubs.iter().enumerate() {
            if ctx.is_cancelled() {
                return Err(JobError::Cancelled);
            }
            let out = media_resolve::heal_stub(
                pool,
                &ctx.state.http,
                *id,
                title,
                *year,
                *is_series,
                &[],
                cfg.tmdb_api_key.as_deref(),
                cfg.imdb_cinemeta_fallback_enabled,
                &cfg.anime_metadata_source_order,
                &cfg.metadata_primary_source,
                args.force,
            )
            .await;
            if out.is_some() {
                healed += 1;
            } else {
                unresolved += 1;
            }
            if (i + 1) % 250 == 0 {
                info!("relink_stub_media: {} done — healed {healed}, unresolved {unresolved}", i + 1);
            }
        }
        info!("relink_stub_media: finished — healed {healed}, still unresolved {unresolved}");
        Ok(())
    }
}

// ─── repair_mislinked_streams ───────────────────────────────────────────────

pub struct RepairMislinkedStreams;

#[derive(Debug, Deserialize)]
pub struct RepairArgs {
    /// Only streams whose release year is at least this.
    #[serde(default = "d_min_year")]
    pub min_stream_year: i32,
    #[serde(default = "d_repair_limit")]
    pub limit: i64,
    #[serde(default)]
    pub dry_run: bool,
}
fn d_min_year() -> i32 {
    2024
}
fn d_repair_limit() -> i64 {
    20000
}

static SITE_PREFIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^\s*(?:www\.)?[a-z0-9-]+\.[a-z]{2,12}\s*[-–:]\s*").expect("valid regex")
});

/// Drop a leading "www.1TamilMV.de - " style site tag before parsing.
pub fn strip_site_prefix(name: &str) -> &str {
    match SITE_PREFIX.find(name) {
        Some(m) => &name[m.end()..],
        None => name,
    }
}

#[async_trait]
impl JobHandler for RepairMislinkedStreams {
    const QUEUE: &'static str = "repair_mislinked_streams";
    const CONCURRENCY: usize = 1;
    const MAX_ATTEMPTS: i32 = 1;
    type Args = RepairArgs;

    async fn run(&self, args: Self::Args, ctx: JobCtx) -> Result<(), JobError> {
        let pool = &ctx.state.pool;
        let cfg = &ctx.state.config;
        // Newer release linked to an older film (> 1 year apart). Movies only:
        // series years legitimately differ per season.
        let rows: Vec<(i32, String, i32, i32, i32)> = sqlx::query_as(
            "SELECT s.id, s.name, y.yr, m.id, m.year FROM stream s \
             JOIN stream_media_link l ON l.stream_id = s.id \
             JOIN media m ON m.id = l.media_id \
             CROSS JOIN LATERAL (SELECT (regexp_match(s.name, '[\\(\\[ ._-]((?:19|20)\\d{2})[\\)\\] ._-]'))[1]::int AS yr) y \
             WHERE m.type::text = 'MOVIE' AND m.year IS NOT NULL \
               AND y.yr >= $1 AND m.year < y.yr - 1 \
             ORDER BY s.id DESC LIMIT $2",
        )
        .bind(args.min_stream_year)
        .bind(args.limit)
        .fetch_all(pool)
        .await?;
        info!("repair_mislinked_streams: {} candidates (dry_run={})", rows.len(), args.dry_run);

        let (mut moved, mut kept, mut unresolved) = (0usize, 0usize, 0usize);
        for (i, (stream_id, name, stream_year, media_id, media_year)) in rows.iter().enumerate() {
            if ctx.is_cancelled() {
                return Err(JobError::Cancelled);
            }
            let parsed = crate::parser::parse_title(strip_site_prefix(name));
            let Some(title) = parsed.title.filter(|t| !t.trim().is_empty()) else {
                unresolved += 1;
                continue;
            };
            let year = parsed.year.or(Some(*stream_year));
            // Only a TMDB match whose title strictly equals the release title
            // (and whose year agrees) may receive the stream.
            let gate = |m: &crate::scrapers::metadata::MetadataMatch| {
                media_resolve::strict_title_match(&title, year, &m.title, m.year)
            };
            let target = match media_resolve::resolve_external_gated(
                pool,
                &ctx.state.http,
                &title,
                year,
                false,
                &[],
                cfg.tmdb_api_key.as_deref(),
                cfg.imdb_cinemeta_fallback_enabled,
                &cfg.anime_metadata_source_order,
                &cfg.metadata_primary_source,
                &gate,
            )
            .await
            {
                media_resolve::External::Found(t) => Some(t),
                _ => None,
            };
            match target {
                Some(t)
                    if t.id != *media_id
                        && t.year.is_none_or(|ty| (ty - stream_year).abs() <= 1) =>
                {
                    if args.dry_run {
                        info!(
                            "repair_mislinked_streams: would move stream {stream_id} '{name}' \
                             from media {media_id} ({media_year}) → {} '{}' ({:?})",
                            t.id, t.title, t.year
                        );
                    } else if let Err(e) =
                        media_resolve::relink_stream(pool, *stream_id, *media_id, t.id).await
                    {
                        warn!("repair_mislinked_streams: stream {stream_id}: {e}");
                        continue;
                    }
                    moved += 1;
                }
                Some(_) => kept += 1,
                None => unresolved += 1,
            }
            if (i + 1) % 500 == 0 {
                info!(
                    "repair_mislinked_streams: {} done — moved {moved}, kept {kept}, unresolved {unresolved}",
                    i + 1
                );
            }
        }
        info!(
            "repair_mislinked_streams: finished — moved {moved}, kept {kept}, unresolved {unresolved}"
        );
        Ok(())
    }
}

// ─── coverage_hunt ──────────────────────────────────────────────────────────

pub struct CoverageHunt;

#[derive(Debug, Deserialize)]
pub struct HuntArgs {
    /// TMDB original-language codes to cover.
    #[serde(default = "d_langs")]
    pub languages: Vec<String>,
    /// Pages (20 films each) of recent releases per language.
    #[serde(default = "d_recent_pages")]
    pub recent_pages: u32,
    /// "Recent" window in days.
    #[serde(default = "d_recent_days")]
    pub recent_days: i64,
    /// Pages of all-time popular films per language.
    #[serde(default = "d_popular_pages")]
    pub popular_pages: u32,
    /// Queue a film for background search when it has fewer streams than this.
    #[serde(default = "d_min_streams")]
    pub min_streams: i32,
}
fn d_langs() -> Vec<String> {
    ["te", "ta", "hi", "ml", "kn"].map(String::from).to_vec()
}
fn d_recent_pages() -> u32 {
    5
}
fn d_recent_days() -> i64 {
    365
}
fn d_popular_pages() -> u32 {
    10
}
fn d_min_streams() -> i32 {
    3
}

#[derive(Debug, Deserialize)]
struct DiscoverPage {
    results: Vec<DiscoverItem>,
    #[serde(default)]
    total_pages: u32,
}
#[derive(Debug, Deserialize)]
struct DiscoverItem {
    id: i64,
    #[serde(default)]
    release_date: Option<String>,
}

#[async_trait]
impl JobHandler for CoverageHunt {
    const QUEUE: &'static str = "coverage_hunt";
    const CONCURRENCY: usize = 1;
    const MAX_ATTEMPTS: i32 = 1;
    type Args = HuntArgs;

    async fn run(&self, args: Self::Args, ctx: JobCtx) -> Result<(), JobError> {
        let Some(key) = ctx.state.config.tmdb_api_key.clone() else {
            return Err(JobError::other("coverage_hunt needs TMDB_API_KEY"));
        };
        let pool = &ctx.state.pool;
        let http = &ctx.state.http;
        let today = chrono::Utc::now().date_naive();
        let since = today - chrono::Duration::days(args.recent_days);

        for lang in &args.languages {
            let mut ids: Vec<i64> = Vec::new();
            // Recent releases (already out), then all-time popular.
            let lists: [(u32, Vec<(&str, String)>); 2] = [
                (
                    args.recent_pages,
                    vec![
                        ("primary_release_date.gte", since.to_string()),
                        ("primary_release_date.lte", today.to_string()),
                    ],
                ),
                (args.popular_pages, vec![("vote_count.gte", "20".to_string())]),
            ];
            for (pages, extra) in lists {
                for page in 1..=pages {
                    let mut q: Vec<(&str, String)> = vec![
                        ("api_key", key.clone()),
                        ("with_original_language", lang.clone()),
                        ("sort_by", "popularity.desc".into()),
                        ("include_adult", "false".into()),
                        ("page", page.to_string()),
                    ];
                    q.extend(extra.iter().cloned());
                    let resp = http
                        .get("https://api.themoviedb.org/3/discover/movie")
                        .query(&q)
                        .send()
                        .await;
                    let Ok(resp) = resp else { break };
                    let Ok(body) = resp.json::<DiscoverPage>().await else {
                        break;
                    };
                    for it in body.results {
                        // Skip unreleased films: nothing to find yet.
                        let released = it
                            .release_date
                            .as_deref()
                            .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
                            .is_some_and(|d| d <= today);
                        if released && !ids.contains(&it.id) {
                            ids.push(it.id);
                        }
                    }
                    if page >= body.total_pages {
                        break;
                    }
                }
            }

            let (mut created_or_found, mut queued, mut covered) = (0usize, 0usize, 0usize);
            for tmdb_id in &ids {
                if ctx.is_cancelled() {
                    return Err(JobError::Cancelled);
                }
                let Some((media, _imdb)) =
                    media_resolve::ensure_media_by_tmdb(pool, http, *tmdb_id, false, &key).await
                else {
                    continue;
                };
                created_or_found += 1;
                let streams: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM stream_media_link WHERE media_id = $1",
                )
                .bind(media.id)
                .fetch_one(pool)
                .await
                .unwrap_or(0);
                if streams < args.min_streams as i64 {
                    background_queue::enqueue(
                        &ctx.state.redis,
                        background_queue::MOVIES_KEY,
                        &background_queue::movie_item_key(media.id),
                    )
                    .await;
                    queued += 1;
                } else {
                    covered += 1;
                }
            }
            info!(
                "coverage_hunt[{lang}]: {} films, {created_or_found} in DB, {covered} covered, \
                 {queued} queued for background search",
                ids.len()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::strip_site_prefix;

    #[test]
    fn strips_site_tags() {
        assert_eq!(
            strip_site_prefix("www.1TamilMV.de - Chor Nikal Ke Bhaga 2 (2026) HQ HDRip"),
            "Chor Nikal Ke Bhaga 2 (2026) HQ HDRip"
        );
        assert_eq!(
            strip_site_prefix("www.5MovieRulz.group - Hail Mary (2026) HQ HDRip"),
            "Hail Mary (2026) HQ HDRip"
        );
        assert_eq!(
            strip_site_prefix("Nakhrewaalii (2026) 1080p WEBRip"),
            "Nakhrewaalii (2026) 1080p WEBRip"
        );
    }
}
