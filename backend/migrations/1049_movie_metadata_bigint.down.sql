-- Fails if any value no longer fits in an integer; that is intended.
ALTER TABLE movie_metadata
    ALTER COLUMN budget TYPE integer,
    ALTER COLUMN revenue TYPE integer;
