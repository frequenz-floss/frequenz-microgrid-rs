// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! [`Grid`]: formulas for the flow through the grid connection point.

use crate::{
    Error, Formula, LogicalMeterHandle, metric,
    quantity::{Power, ReactivePower},
};

/// The microgrid's connection to the grid.
///
/// Created with [`Microgrid::grid`](crate::Microgrid::grid). Its formulas
/// measure the total flow through the [grid connection point][gcp].
///
/// [gcp]: crate::client::ElectricalComponentCategory::GridConnectionPoint
#[derive(Clone)]
pub struct Grid {
    logical_meter: LogicalMeterHandle,
}

impl Grid {
    pub(crate) fn new(logical_meter: LogicalMeterHandle) -> Self {
        Self { logical_meter }
    }

    /// Returns a formula for the active power at the grid connection point.
    ///
    /// Positive values are power drawn from the grid, and negative values are
    /// power fed into it. This is the formula that [`LogicalMeterHandle::grid`]
    /// gives for [`AcPowerActive`](metric::AcPowerActive).
    pub fn power(&self) -> Result<Formula<Power>, Error> {
        self.logical_meter.grid::<metric::AcPowerActive>()
    }

    /// Returns a formula for the reactive power at the grid connection point.
    ///
    /// Positive values are inductive: the current flowing into the microgrid
    /// lags the voltage. Negative values are capacitive: that current leads the
    /// voltage. The API states this sign convention for reactive-power
    /// setpoints; it states none for measured values, so this assumes the
    /// meters use it too.
    ///
    /// This is the formula that [`LogicalMeterHandle::grid`] gives for
    /// [`AcPowerReactive`](metric::AcPowerReactive).
    pub fn reactive_power(&self) -> Result<Formula<ReactivePower>, Error> {
        self.logical_meter.grid::<metric::AcPowerReactive>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::test_utils::MockComponent;
    use crate::microgrid::test_utils::{handles, last_sample};

    /// A grid connection point with two meters, 2 and 3, both connected
    /// directly to it. Meter 2 sends 4000 W and 1000 VAR, meter 3 sends -1000 W
    /// and 3000 VAR: 3000 W and 4000 VAR in all.
    async fn two_meter_grid() -> Grid {
        let meter = |id, p, q| {
            MockComponent::meter(id)
                .with_power(vec![p; 10])
                .with_reactive_power(vec![q; 10])
        };
        let graph = MockComponent::grid(1)
            .with_children(vec![meter(2, 4000.0, 1000.0), meter(3, -1000.0, 3000.0)]);
        Grid::new(handles(graph).await.1)
    }

    #[tokio::test(start_paused = true)]
    async fn grid_power_and_reactive_power_sum_the_meters() {
        let grid = two_meter_grid().await;
        let power = last_sample(grid.power().unwrap(), 4).await;
        let reactive_power = last_sample(grid.reactive_power().unwrap(), 4).await;
        assert_eq!(power.value().map(|p| p.as_watts()), Some(3000.0));
        assert_eq!(
            reactive_power.value().map(|q| q.as_volt_amperes_reactive()),
            Some(4000.0)
        );
    }
}
