-- Local patch: split media rows that own several IMDb ids (pollution from old
-- over-eager title merges). Mutates media/stream links, so it ships DISABLED
-- and in dry-run mode; enable / flip dry_run by hand after reviewing the logs.
INSERT INTO cron_jobs (name, schedule, queue, payload, enabled) VALUES
    ('split_multi_imdb_media', '0 4 * * SAT', 'split_multi_imdb_media', '{"dry_run": true}', false)
ON CONFLICT (name) DO NOTHING;
