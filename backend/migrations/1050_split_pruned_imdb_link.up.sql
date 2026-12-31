-- Local patch: IMDb ids that split_multi_imdb_media removed from a row (with
-- `prune`) because they could not be fetched or told apart from the row's
-- well-established keeper id. Kept so any of them can be restored by hand.
CREATE TABLE IF NOT EXISTS split_pruned_imdb_link (
    id          serial PRIMARY KEY,
    media_id    integer NOT NULL,
    external_id varchar NOT NULL,
    keeper_imdb varchar NOT NULL,
    created_at  timestamptz,
    pruned_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_split_pruned_imdb_link_media ON split_pruned_imdb_link (media_id);
