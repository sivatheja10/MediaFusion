-- Local patch: the cron crate rejects day-of-week 0; use SUN. The coverage
-- jobs mutate media/stream links, so they ship disabled and are enabled by
-- hand after a reviewed trial run.
UPDATE cron_jobs SET schedule = '0 5 * * SUN' WHERE name = 'repair_mislinked_streams';
UPDATE cron_jobs SET enabled = false
 WHERE name IN ('relink_stub_media', 'repair_mislinked_streams', 'coverage_hunt');
