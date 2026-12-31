-- Local patch: coverage jobs (stub relink, mislink repair, Indian coverage hunt).
INSERT INTO cron_jobs (name, schedule, queue, payload, enabled) VALUES
    ('relink_stub_media', '30 3 * * *', 'relink_stub_media', '{"days": 120, "force": false}', true),
    ('repair_mislinked_streams', '0 5 * * 0', 'repair_mislinked_streams', '{"min_stream_year": 2025}', true),
    ('coverage_hunt', '0 6 * * *', 'coverage_hunt', '{}', true)
ON CONFLICT (name) DO NOTHING;
