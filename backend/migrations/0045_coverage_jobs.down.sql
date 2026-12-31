DELETE FROM cron_jobs WHERE name IN ('relink_stub_media', 'repair_mislinked_streams', 'coverage_hunt');
