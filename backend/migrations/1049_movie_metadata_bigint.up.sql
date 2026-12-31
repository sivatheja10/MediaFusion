-- Local patch: budget/revenue are i64 in the code but INTEGER here, so storing
-- any film that grossed more than $2.147B (Titanic, Avatar, Endgame, ...)
-- fails with "integer out of range" and the whole metadata write is lost.
ALTER TABLE movie_metadata
    ALTER COLUMN budget TYPE bigint,
    ALTER COLUMN revenue TYPE bigint;
