//! Local patch: keep forum-site domains current.
//!
//! Torrent forums (TamilMV, MovieRulz, TamilBlasters) change domains every few
//! weeks. This job probes each configured homepage; when one stops answering
//! with the expected page, it looks for the new domain (the old domain's
//! redirect, the community domain lists, then common TLD variants), verifies
//! the candidate serves the same site, and stores it in a Redis override that
//! `scraper_config::load` applies on top of the configured homepage.

use async_trait::async_trait;
use fred::prelude::*;
use serde::Deserialize;
use std::time::Duration;
use tracing::{info, warn};

use crate::{
    jobs::{
        error::JobError,
        handler::{JobCtx, JobHandler},
    },
    scrapers::scraper_config,
};

/// Redis hash: spider key → homepage URL.
pub const OVERRIDE_KEY: &str = "scraper_domain_override";

const COMMUNITY_LISTS: &[&str] = &[
    "https://raw.githubusercontent.com/phisher98/TVVVV/main/domains.json",
    "https://raw.githubusercontent.com/SaurabhKaperwan/Utils/main/urls.json",
];

struct Site {
    key: &'static str,
    /// Keys used for this site in the community lists.
    list_keys: &'static [&'static str],
    /// Every marker must appear (case-insensitive) on a healthy homepage.
    markers: &'static [&'static str],
    /// `{tld}` template for guessing, e.g. "https://www.1tamilmv.{tld}".
    guess: Option<&'static str>,
}

const SITES: &[Site] = &[
    Site {
        key: "tamilmv",
        list_keys: &["tamilmv", "1tamilmv"],
        markers: &["tamilmv", "index.php?/forums"],
        guess: Some("https://www.1tamilmv.{tld}"),
    },
    Site {
        key: "movierulz",
        list_keys: &["5movierulz", "movierulz"],
        markers: &["movierulz"],
        guess: Some("https://www.5movierulz.{tld}"),
    },
    Site {
        key: "tamil_blasters",
        list_keys: &["tamilblasters", "1tamilblasters"],
        markers: &["tamilblasters", "index.php?/forums"],
        guess: None,
    },
];

const GUESS_TLDS: &[&str] = &[
    "ch", "fi", "app", "se", "pe", "im", "do", "tf", "how", "boo", "gs", "ms", "tw", "equipment",
    "gripe", "rest", "bike", "camp", "cool", "work", "ltd", "org", "net", "com",
];

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct DomainWatchArgs {
    /// Probe and log, but don't store overrides.
    pub dry_run: bool,
}

pub struct DomainWatch;

#[async_trait]
impl JobHandler for DomainWatch {
    const QUEUE: &'static str = "domain_watch";
    const CONCURRENCY: usize = 1;
    const MAX_ATTEMPTS: i32 = 1;
    type Args = DomainWatchArgs;

    async fn run(&self, args: Self::Args, ctx: JobCtx) -> Result<(), JobError> {
        let http = &ctx.state.http;
        let redis = &ctx.state.redis;
        let config = scraper_config::load(&ctx.state).await;
        let lists = fetch_lists(http).await;

        for site in SITES {
            let Some(current) = config
                .get(site.key)
                .and_then(|v| v.get("homepage"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim_end_matches('/').to_string())
            else {
                continue;
            };
            match probe(http, &current, site.markers).await {
                Probe::Healthy(final_origin) if final_origin == current => {
                    info!("domain_watch: {} ok at {current}", site.key);
                    continue;
                }
                Probe::Healthy(moved) => {
                    // Same site, served from a new origin after a redirect.
                    adopt(redis, site.key, &current, &moved, args.dry_run).await;
                    continue;
                }
                Probe::Dead(why) => {
                    warn!("domain_watch: {} unhealthy at {current} ({why}); searching", site.key)
                }
            }

            let mut candidates: Vec<String> = Vec::new();
            for list in &lists {
                for k in site.list_keys {
                    if let Some(u) = list
                        .as_object()
                        .and_then(|o| o.iter().find(|(key, _)| key.eq_ignore_ascii_case(k)))
                        .and_then(|(_, v)| v.as_str())
                    {
                        candidates.push(u.trim_end_matches('/').to_string());
                    }
                }
            }
            if let Some(tpl) = site.guess {
                candidates.extend(GUESS_TLDS.iter().map(|t| tpl.replace("{tld}", t)));
            }
            candidates.retain(|c| c != &current);
            candidates.dedup();

            let mut found = None;
            for c in candidates {
                if let Probe::Healthy(origin) = probe(http, &c, site.markers).await {
                    found = Some(origin);
                    break;
                }
            }
            match found {
                Some(new) => adopt(redis, site.key, &current, &new, args.dry_run).await,
                None => warn!("domain_watch: {} — no working domain found", site.key),
            }
        }
        Ok(())
    }
}

enum Probe {
    /// Healthy; carries the origin the page was finally served from.
    Healthy(String),
    Dead(String),
}

async fn probe(http: &reqwest::Client, url: &str, markers: &[&str]) -> Probe {
    let resp = match http
        .get(format!("{url}/"))
        .header(
            "user-agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
        )
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return Probe::Dead(e.to_string()),
    };
    if !resp.status().is_success() {
        return Probe::Dead(format!("HTTP {}", resp.status()));
    }
    let origin = resp.url().origin().ascii_serialization();
    let Ok(body) = resp.text().await else {
        return Probe::Dead("unreadable body".into());
    };
    let lower = body.to_lowercase();
    match markers.iter().find(|m| !lower.contains(&m.to_lowercase())) {
        None => Probe::Healthy(origin),
        Some(missing) => Probe::Dead(format!("marker '{missing}' missing")),
    }
}

async fn fetch_lists(http: &reqwest::Client) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for url in COMMUNITY_LISTS {
        match http.get(*url).timeout(Duration::from_secs(20)).send().await {
            Ok(r) if r.status().is_success() => {
                if let Ok(v) = r.json::<serde_json::Value>().await {
                    out.push(v);
                }
            }
            _ => warn!("domain_watch: could not fetch {url}"),
        }
    }
    out
}

async fn adopt(redis: &fred::clients::Client, key: &str, old: &str, new: &str, dry_run: bool) {
    if dry_run {
        warn!("domain_watch: {key} would move {old} → {new} (dry run)");
        return;
    }
    let _: Result<(), _> = redis.hset(OVERRIDE_KEY, (key, new)).await;
    // Drop the cached config so spiders pick up the override on their next run.
    let _: Result<i64, _> = redis.del(scraper_config::CACHE_KEY).await;
    warn!("domain_watch: {key} moved {old} → {new} (override stored)");
}
