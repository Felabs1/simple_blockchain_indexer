-- Tables used by the indexer (src/main.rs).

-- Single-row bookmark: the highest block whose events have been saved.
CREATE TABLE IF NOT EXISTS indexer_state (
    id         INTEGER PRIMARY KEY,
    last_block NUMERIC NOT NULL
);

-- Set this to the contract's deployment block (minus one) to skip empty history.
INSERT INTO indexer_state (id, last_block) VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

-- One row per HighFived event.
CREATE TABLE IF NOT EXISTS high_fives (
    id              BIGSERIAL PRIMARY KEY,
    sender          TEXT    NOT NULL,
    receiver        TEXT    NOT NULL,
    block_timestamp NUMERIC NOT NULL
);
