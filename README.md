# simple_blockchain_indexer

A crash-tolerant EVM event indexer in Rust. It watches a smart contract for `HighFived(address from, address to, uint256 timestamp)` events and stores them in PostgreSQL. It first **backfills** history over HTTP from the last block it saved, then switches to a **live WebSocket subscription**, so it can be stopped and restarted without losing or skipping events.

## How it works

```
             start
               │
   read last_block from indexer_state
               │
   ┌───────────▼────────────┐   HTTP eth_getLogs in block batches
   │  Phase 1: backfill     │ ─────────────────────────────────►  RPC node
   └───────────┬────────────┘
               │ caught up to chain head
   ┌───────────▼────────────┐   WS eth_subscribe("logs")
   │  Phase 2: live stream  │ ─────────────────────────────────►  RPC node
   └───────────┬────────────┘
               │ each log
   decode with alloy's sol! types
               │
   one DB transaction: INSERT event + advance last_block
```

- **Typed decoding.** The event is declared with alloy's `sol!` macro, which generates a Rust type; logs that fail to decode are skipped.
- **Atomic progress.** Saving the event and moving the `last_block` bookmark happen in **one Postgres transaction**, so a crash can never record an event without its bookmark or the reverse. The bookmark only moves forward (`WHERE last_block < $1`).
- **Shared write path.** Backfill and live mode both call the same `process_and_save_log`, so there is one code path to test.
- **Polite backfill.** Logs are fetched in small block ranges with a short delay between requests, to stay under RPC rate limits.

## Run it

1. Create the database tables:

   ```bash
   psql "$DATABASE_URL" -f schema.sql
   ```

2. Copy `.env.example` to `.env` and fill in your RPC endpoints and contract address.

3. Build and run. `sqlx::query!` checks the SQL against the database at compile time, so `DATABASE_URL` must be set when building:

   ```bash
   cargo run
   ```

## Stack

Rust 2024 · Tokio · [alloy](https://github.com/alloy-rs/alloy) (HTTP + WS providers, `sol!`) · sqlx (Postgres, compile-time-checked queries) · eyre

## Limitations / next steps

- **Reorgs are not handled.** Recently indexed blocks could be orphaned; a production indexer would wait for N confirmations or track block hashes and roll back.
- The bookmark only advances when a matching event is found, so empty block ranges are re-scanned after a restart. Updating the bookmark after each backfill batch would fix that.
- A WebSocket disconnect ends the program; it should reconnect and resume via backfill.
- Batch size is hard-coded; make it configurable and adaptive to the provider's limits.
- No duplicate guard: a unique key on `(tx_hash, log_index)` would make re-processing idempotent.
