use alloy::{providers::{Provider, ProviderBuilder, WsConnect}, rpc::types::Filter, sol};
use futures_util::stream::StreamExt;
use eyre::Result;
use dotenv::dotenv;
use std::env;


// DEFINE THE ARTIFACTS
// the sol! macro allows us to write solidity code directly in rust
// it generates a rust struct named HighFived that matches the event.
sol! {
    event HighFived(address indexed from, address indexed to, uint256 timestamp);
}


#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    // 1. Setup Connection
   
    let rpc_url = env::var("RPC_URL").expect("RPC_URL must be set in .env file");
    println!("connecting to {}", rpc_url);


    let ws = WsConnect::new(rpc_url);
    let provider = ProviderBuilder::new().on_ws(ws).await?;


    // define the target contract, 
    // this is where you deployed HighFive.sol

    let contract_address = env::var("CONTRACT_ADDRESS").expect("CONTRACT_ADDRESS must be set in the .env file").parse::<alloy::primitives::Address>()?;

    // create the filter
    // we tell the node, only send logs from this contract and matching this signature

    let filter = Filter::new().address(contract_address).event("HighFived(address,address,uint256)");

    // subscribe to the logs
    let sub = provider.subscribe_logs(&filter).await?;
    let mut stream = sub.into_stream();

    println!("listening for HighFived events...");

    // the indexing loop
    while let Some(log) = stream.next().await {
        // try to decode the raw log into our highfived struct
        // log.log_decode() acts as bridge between Raw Hex and Rust structs
        match log.log_decode::<HighFived>() {
            Ok(decoded) => {
                // inner contains the actual events arguments
                let events = decoded.inner;

                println!("HIGH FIVE DETECTED!!!\n From: {:?}\n To: {:?}\n At: {:?}\n", events.from, events.to, events.timestamp);

                // DATA STORAGE STEP
                // ... IN A REAL indexer you would write 
                // sqlx::query("INSERT INTO high_fives (from, to, time) VALUES ($1, $2, $3)")
                //     .execute(&pool).await?;
            }
            Err(e) => {
                eprintln!("Error decoding log: {:?}", e);
            }
        }
    }

    Ok(())
}


