use alloy::{providers::{Provider, ProviderBuilder, WsConnect}, rpc::types::Filter, sol};
use futures_util::stream::StreamExt;
use eyre::Result;
use sqlx::{postgres::PgPoolOptions, Pool, Postgres};
use dotenv::dotenv;
use std::env;


// DEFINE THE ARTIFACTS
// the sol! macro allows us to write solidity code directly in rust
// it generates a rust struct named HighFived that matches the event.
sol! {
    event HighFived(address indexed from, address indexed to, uint256 timestamp);
}

async fn get_last_processed_block(pool: &sqlx::PgPool) -> Result<u64> {
    let row = sqlx::query!(
        "SELECT last_block FROM indexer_state WHERE id = 1"
    )
    .fetch_one(pool)
    .await?;

    let last_block = row.last_block.to_string().parse::<u64>()?;
    Ok(last_block)
}

// --- HELPER 2: PROCESS & save a single log --
// we extracted this so both backfill and live listener , can use the same saving logic

async fn process_and_save_log(pool: &Pool<Postgres>, log: alloy::rpc::types::Log) -> Result<()> {
    // only process if decoding works
    if let Ok(decoded) = log.log_decode::<HighFived>() {
        let event = decoded.inner;
        let block_number = log.block_number.unwrap_or(0);

        let from_addr = format!("{:?}", event.from);
        let to_addr = format!("{:?}", event.to);
        let timestamp = event.timestamp.to_string();


        println!("   > Block #{}: High Five {} -> {}", block_number, from_addr, to_addr);

        let mut tx = pool.begin().await?;

        // 1. Insert Event
        sqlx::query!(
            r#"INSERT INTO high_fives (sender, receiver, block_timestamp) VALUES ($1, $2, $3::numeric)"#,
            from_addr, to_addr, timestamp as String
        )
        .execute(&mut *tx).await?;

        // 2. Update Bookmark
        sqlx::query!(
            r#"UPDATE indexer_state SET last_block = $1::numeric WHERE id = 1 AND last_block < $1::numeric"#,
            block_number as i64
        )
        .execute(&mut *tx).await?;

        tx.commit().await?;

    }

    Ok(())
}


// --- PHASE 1: THE BACKFILL ENGINE ---

async fn backfill_history(
    pool: &Pool<Postgres>,
    rpc_http_url: &str,
    contract_addr: alloy::primitives::Address,
    start_from: u64
) -> Result <()> {
    println!("starting backfill phase");

    // use http for backfill (standard request/response is better for batching than WS)
    let provider = ProviderBuilder::new().on_http(rpc_http_url.parse()?);

    // get the current head of the chain
    let current_chain_height = provider.get_block_number().await?;
    println!(" > Chain Head #{} | my DB: #{}", current_chain_height, start_from);

    if start_from >= current_chain_height {
        println!("  > No backfill needed. We are up to date.");
        return Ok(());
    }

    // loop in chunks (eg 1000 blocks at a time)
    let batch_size = 10;
    let mut cursor = start_from + 1;

    while cursor <= current_chain_height {
        let end = std::cmp::min(cursor + batch_size - 1, current_chain_height);
        println!("  > fetching logs from #{} to #{}...", cursor, end);

        let filter = Filter::new()
        .address(contract_addr)
        .event("HighFived(address,address,uint256)")
        .from_block(cursor)
        .to_block(end);


        // fetch all logs in this range
        let logs = provider.get_logs(&filter).await?;

        // process them one by one
        for log in logs {
            process_and_save_log(pool, log).await?;
        }

        // Move cursor forward
        cursor = end + 1;

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    println!("backfill complete");
    Ok(())
}


#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    // 1. Setup Connection

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // define URLS 
    let rpc_http = env::var("RPC_HTTP_URL").expect("httpurl must be set");
    let rpc_ws = env::var("RPC_URL").expect("rpc wss url must be set");
     let contract_address = env::var("CONTRACT_ADDRESS").expect("CONTRACT_ADDRESS must be set in the .env file").parse::<alloy::primitives::Address>()?;

    // connect to the database

    let pool = PgPoolOptions::new().max_connections(5).connect(&db_url).await?;
    println!("connected to the database.");

   // check where we left off
    let last_known_block = get_last_processed_block(&pool).await?;

    // run backfill ( catch up to now)
    backfill_history(&pool, &rpc_http, contract_address, last_known_block).await?;

    // start listening (live mode)
    println!("switching to live websocket listener...");
    let ws = WsConnect::new(rpc_ws);
    let provider = ProviderBuilder::new().on_ws(ws).await?;

    let filter = Filter::new().address(contract_address).event("HighFived(address,address,uint256)");

    // subscribe to the logs
    let sub = provider.subscribe_logs(&filter).await?;
    let mut stream = sub.into_stream();

    println!("listening for HighFived events...");

    // the indexing loop
    while let Some(log) = stream.next().await {
        process_and_save_log(&pool, log).await?;
    }

    Ok(())
}


