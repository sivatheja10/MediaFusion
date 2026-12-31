-- Local patch: forum-domain watch every 6h (only writes a Redis homepage
-- override after verifying the new domain serves the same site).
INSERT INTO cron_jobs (name, schedule, queue, payload, enabled) VALUES
    ('domain_watch', '15 */6 * * *', 'domain_watch', '{}', true)
ON CONFLICT (name) DO NOTHING;
