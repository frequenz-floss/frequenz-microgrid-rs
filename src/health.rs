// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! Health of an electrical component, judged from one telemetry message.

use std::collections::HashSet;
use std::sync::LazyLock;

use crate::client::proto::common::microgrid::electrical_components::{
    ElectricalComponentStateCode, ElectricalComponentTelemetry,
};

/// A set of state codes in which a component is healthy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum HealthyStates {
    /// The states in which the components of a battery pool, its batteries and
    /// the inverters in front of them, are healthy.
    BatteryPool,
}

impl HealthyStates {
    /// The state codes in the set.
    pub(crate) fn codes(self) -> &'static HashSet<ElectricalComponentStateCode> {
        static BATTERY_POOL: LazyLock<HashSet<ElectricalComponentStateCode>> =
            LazyLock::new(|| {
                HashSet::from([
                    ElectricalComponentStateCode::Ready,
                    ElectricalComponentStateCode::Standby,
                    ElectricalComponentStateCode::Charging,
                    ElectricalComponentStateCode::Discharging,
                    ElectricalComponentStateCode::RelayClosed,
                ])
            });
        match self {
            HealthyStates::BatteryPool => &BATTERY_POOL,
        }
    }
}

impl std::fmt::Display for HealthyStates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HealthyStates::BatteryPool => f.write_str("BATTERY_POOL"),
        }
    }
}

/// Whether `telemetry` reports a healthy component: no state snapshot carries
/// an error, and every state code is in `healthy_state_codes`. A message
/// without a state snapshot is healthy.
///
/// A state code this crate does not know makes the component unhealthy, and is
/// logged.
pub(crate) fn is_healthy(
    telemetry: &ElectricalComponentTelemetry,
    healthy_state_codes: &HashSet<ElectricalComponentStateCode>,
) -> bool {
    for snapshot in &telemetry.state_snapshots {
        if !snapshot.errors.is_empty() {
            return false;
        }
        for &code in &snapshot.states {
            let Ok(state) = ElectricalComponentStateCode::try_from(code) else {
                tracing::warn!(
                    component_id = telemetry.electrical_component_id,
                    code,
                    "Component reports an unknown state code"
                );
                return false;
            };
            if !healthy_state_codes.contains(&state) {
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
pub(crate) mod test_utils {
    use crate::client::proto::common::microgrid::electrical_components::{
        ElectricalComponentStateSnapshot, ElectricalComponentTelemetry,
    };

    /// A message from `component_id` with one state snapshot of `states`, and
    /// `errors` errors.
    pub(crate) fn state_telemetry(
        component_id: u64,
        states: Vec<i32>,
        errors: usize,
    ) -> ElectricalComponentTelemetry {
        ElectricalComponentTelemetry {
            electrical_component_id: component_id,
            state_snapshots: vec![ElectricalComponentStateSnapshot {
                states,
                errors: (0..errors).map(|_| Default::default()).collect(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_utils::state_telemetry;
    use super::*;

    fn healthy_codes() -> HashSet<ElectricalComponentStateCode> {
        HashSet::from([ElectricalComponentStateCode::Ready])
    }

    #[test]
    fn listed_state_without_errors_is_healthy() {
        let data = state_telemetry(7, vec![ElectricalComponentStateCode::Ready as i32], 0);
        assert!(is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn no_state_snapshot_is_healthy() {
        let data = ElectricalComponentTelemetry {
            electrical_component_id: 7,
            ..Default::default()
        };
        assert!(is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn error_makes_a_listed_state_unhealthy() {
        let data = state_telemetry(7, vec![ElectricalComponentStateCode::Ready as i32], 1);
        assert!(!is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn unlisted_state_is_unhealthy() {
        let data = state_telemetry(7, vec![ElectricalComponentStateCode::Error as i32], 0);
        assert!(!is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn unknown_state_code_is_unhealthy() {
        let data = state_telemetry(7, vec![9999], 0);
        assert!(!is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn a_listed_and_an_unlisted_state_are_unhealthy() {
        let data = state_telemetry(
            7,
            vec![
                ElectricalComponentStateCode::Ready as i32,
                ElectricalComponentStateCode::Off as i32,
            ],
            0,
        );
        assert!(!is_healthy(&data, &healthy_codes()));
    }

    #[test]
    fn every_state_snapshot_must_be_healthy() {
        // The unhealthy snapshot sits between two healthy ones.
        let mut data = state_telemetry(7, vec![ElectricalComponentStateCode::Ready as i32], 0);
        let healthy = data.state_snapshots[0].clone();
        let mut with_error = healthy.clone();
        with_error.errors.push(Default::default());
        data.state_snapshots.extend([with_error, healthy]);
        assert!(!is_healthy(&data, &healthy_codes()));
    }
}
