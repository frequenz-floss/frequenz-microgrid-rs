// License: MIT
// Copyright © 2025 Frequenz Energy-as-a-Service GmbH

#![doc = include_str!("../README.md")]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unimplemented,
        clippy::todo,
        clippy::unreachable,
    )
)]

mod bounds;
pub use bounds::Bounds;

pub mod client;
pub use client::{
    MicrogridClientConfig, MicrogridClientHandle, SetPowerAccepted, SetPowerOutcome,
    SetPowerOutcomeReceiver, SetPowerQuantity,
};

mod error;
pub use error::{Error, ErrorKind};

pub mod quantity;

mod sample;
pub use sample::Sample;

mod logical_meter;
pub use logical_meter::{Formula, FormulaOperand, LogicalMeterConfig, LogicalMeterHandle};

// Re-exported so callers can build the config accepted by
// [`LogicalMeterConfig::with_component_graph_config`] without depending on the
// component-graph crate directly.
pub use frequenz_microgrid_component_graph::ComponentGraphConfig;

pub mod metric;

pub(crate) mod health;
pub(crate) mod wall_clock_timer;

mod microgrid;
pub use microgrid::{
    BatteryPool, BatteryPoolSnapshot, ComponentHealthPartition, Grid, InverterBatteryGroup,
    InverterBatteryGroupStatus, Microgrid, PvPool, PvPoolSnapshot, SteamBoilerPool,
    SteamBoilerPoolSnapshot,
};

#[cfg(any(test, feature = "test-utils"))]
pub use client::test_utils;
