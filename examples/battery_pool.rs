// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

use std::fmt::Display;

use chrono::TimeDelta;
use frequenz_microgrid::Microgrid;
use frequenz_microgrid::{Error, LogicalMeterConfig};
use tracing_subscriber::{
    EnvFilter,
    fmt::{self},
    prelude::*,
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    tracing_subscriber::registry()
        .with(EnvFilter::new("info,frequenz_microgrid=warn"))
        .with(fmt::layer().with_file(true).with_line_number(true))
        .init();

    let microgrid = Microgrid::try_new(
        "http://[::1]:8800",
        LogicalMeterConfig::new(TimeDelta::try_seconds(1).unwrap()),
    )
    .await?;

    let mut battery_pool = microgrid.battery_pool(None)?;
    let mut power_rx = battery_pool.power()?.subscribe().await?;
    let mut soc_rx = battery_pool.soc().subscribe().await?;
    let mut capacity_rx = battery_pool.capacity().subscribe().await?;

    let mut soc = None;
    let mut capacity = None;

    loop {
        tokio::select! {
            Ok(v)= soc_rx.recv() => {
                soc = v.value();
            }
            Ok(v) = capacity_rx.recv() => {
                capacity = v.value();
            }
            Ok(v) = power_rx.recv() => {
                println!(
                    "Battery Power: {}, Capacity: {}, SoC: {}",
                    option_to_string(v.value()),
                    option_to_string(capacity),
                    option_to_string(soc)
                );
            }
            else => {
                break;
            }
        }
    }

    Ok(())
}

fn option_to_string<T: Display>(inp: Option<T>) -> String {
    match inp {
        Some(v) => v.to_string(),
        None => String::from("None"),
    }
}
