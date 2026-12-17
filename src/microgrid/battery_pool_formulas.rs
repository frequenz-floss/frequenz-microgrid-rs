// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! The expressions behind a battery pool's capacity and SoC formulas.
//!
//! Each expression is built per battery from the pool's inverter-battery
//! groups. A battery counts only while it is healthy and at least one inverter
//! of its group is healthy, by the battery pool's healthy states. Only the
//! first bounds entry of a SoC sample is read, and a battery counts only while
//! that entry has both limits.

use frequenz_microgrid_formula_engine as engine;

use crate::client::proto::common::metrics::Metric as MetricPb;
use crate::health::HealthyStates;
use crate::logical_meter::formula::{Field, Key};
use crate::microgrid::InverterBatteryGroup;

/// A formula engine expression over this crate's leaf keys.
type EngineFormula = engine::Formula<f32, Key>;

/// The pool's usable capacity in watt-hours: the sum over its batteries of
/// `capacity * max(upper - lower, 0) / 100`, where `lower` and `upper` are the
/// battery's SoC bounds in percent.
///
/// A battery with a missing input does not count. `None` when no battery
/// counts.
pub(crate) fn usable_capacity(groups: &[InverterBatteryGroup]) -> EngineFormula {
    let usable_capacities: Vec<_> = per_battery(groups, battery_usable_capacity).collect();
    let total = sum(usable_capacities
        .iter()
        .map(|usable| usable.clone().coalesce(constant(0.0))));
    total + zero_while_any(usable_capacities)
}

/// The pool's SoC in percent: each battery's SoC, scaled to its SoC bounds and
/// clamped to 0-100 %, weighted by the battery's usable capacity.
///
/// A battery with a missing input does not count, and one whose bounds are
/// equal or inverted has no weight. `None` when no battery counts, or when the
/// usable capacity of those that do is zero.
pub(crate) fn soc(groups: &[InverterBatteryGroup]) -> EngineFormula {
    let (weighted, weights): (Vec<_>, Vec<_>) = per_battery(groups, |battery, gate| {
        let usable = battery_usable_capacity(battery, gate);
        let soc = leaf(battery, Field::Value(MetricPb::BatterySocPct));
        (
            (usable.clone() * battery_scaled_soc(battery)).coalesce(constant(0.0)),
            // A battery whose SoC is missing leaves the weights too.
            (usable * present(soc)).coalesce(constant(0.0)),
        )
    })
    .unzip();
    // Rounding can take the mean of SoCs clamped to 100 % a little above 100.
    (sum(weighted) / sum(weights)).min(constant(100.0))
}

/// `(soc - lower) / max(upper - lower, 0) * 100`, clamped to 0-100 %, for one
/// battery. `None` when the bounds are equal or inverted.
fn battery_scaled_soc(battery: u64) -> EngineFormula {
    let soc = leaf(battery, Field::Value(MetricPb::BatterySocPct));
    let lower = leaf(battery, Field::LowerBound(MetricPb::BatterySocPct));
    ((soc - lower) / soc_span(battery) * constant(100.0))
        .max(constant(0.0))
        .min(constant(100.0))
}

fn leaf(component_id: u64, field: Field) -> EngineFormula {
    EngineFormula::Component(Key {
        component_id,
        field,
    })
}

fn constant(value: f32) -> EngineFormula {
    EngineFormula::Constant(Some(value))
}

/// 1 while `expr` has a value, `None` while it has none.
fn present(expr: EngineFormula) -> EngineFormula {
    expr * constant(0.0) + constant(1.0)
}

/// 0 while at least one of `exprs` has a value, `None` while none has.
fn zero_while_any(exprs: impl IntoIterator<Item = EngineFormula>) -> EngineFormula {
    exprs
        .into_iter()
        .map(|expr| expr * constant(0.0))
        .reduce(EngineFormula::coalesce)
        .unwrap_or(EngineFormula::Constant(None))
}

/// `f` for every battery of every group, given the battery's gate: 1 while the
/// battery and at least one inverter of its group are healthy, `None`
/// otherwise.
fn per_battery<'a, T>(
    groups: &'a [InverterBatteryGroup],
    f: impl Fn(u64, EngineFormula) -> T + Copy + 'a,
) -> impl Iterator<Item = T> + 'a {
    groups.iter().flat_map(move |group| {
        let inverters = inverters_gate(group);
        group
            .battery_ids
            .iter()
            .map(move |&battery| f(battery, health(battery) * inverters.clone()))
    })
}

/// 1 while the component is healthy, `None` otherwise.
fn health(component_id: u64) -> EngineFormula {
    leaf(component_id, Field::Health(HealthyStates::BatteryPool))
}

/// 1 while at least one inverter of `group` is healthy, `None` otherwise.
fn inverters_gate(group: &InverterBatteryGroup) -> EngineFormula {
    let mut healths = group.inverter_ids.iter().map(|&inverter| health(inverter));
    match healths.next() {
        Some(first) => first.avg(healths),
        None => EngineFormula::Constant(None),
    }
}

/// `capacity * max(upper - lower, 0) / 100 * gate` for one battery, in
/// watt-hours. `None` while its capacity, either SoC bound or `gate` is `None`,
/// or the result is not finite.
fn battery_usable_capacity(battery: u64, gate: EngineFormula) -> EngineFormula {
    let capacity = leaf(battery, Field::Value(MetricPb::BatteryCapacity));
    capacity * soc_span(battery) / constant(100.0) * gate
}

/// `max(upper - lower, 0)` for one battery's SoC bounds, in percent.
fn soc_span(battery: u64) -> EngineFormula {
    let lower = leaf(battery, Field::LowerBound(MetricPb::BatterySocPct));
    let upper = leaf(battery, Field::UpperBound(MetricPb::BatterySocPct));
    (upper - lower).max(constant(0.0))
}

/// The sum of `terms`: `None` when any term is `None`, or when there are no
/// terms.
fn sum(terms: impl IntoIterator<Item = EngineFormula>) -> EngineFormula {
    terms
        .into_iter()
        .reduce(|sum, term| sum + term)
        .unwrap_or(EngineFormula::Constant(None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::microgrid::test_utils::group;
    use engine::Reading;
    use std::collections::HashMap;

    type Readings = Vec<(Key, Option<f32>)>;

    fn key(component_id: u64, field: Field) -> Key {
        Key {
            component_id,
            field,
        }
    }

    /// A healthy battery's readings: capacity in Wh, SoC bounds and SoC in
    /// percent.
    fn battery(id: u64, capacity: f32, lower: f32, upper: f32, soc: f32) -> Readings {
        vec![
            (
                key(id, Field::Value(MetricPb::BatteryCapacity)),
                Some(capacity),
            ),
            (
                key(id, Field::LowerBound(MetricPb::BatterySocPct)),
                Some(lower),
            ),
            (
                key(id, Field::UpperBound(MetricPb::BatterySocPct)),
                Some(upper),
            ),
            (key(id, Field::Value(MetricPb::BatterySocPct)), Some(soc)),
            healthy(id),
        ]
    }

    /// A missing reading of `field` on battery 4.
    fn missing(field: Field) -> (Key, Option<f32>) {
        (key(4, field), None)
    }

    fn healthy(component_id: u64) -> (Key, Option<f32>) {
        (
            key(component_id, Field::Health(HealthyStates::BatteryPool)),
            Some(1.0),
        )
    }

    fn unhealthy(component_id: u64) -> (Key, Option<f32>) {
        (
            key(component_id, Field::Health(HealthyStates::BatteryPool)),
            None,
        )
    }

    /// Battery 4 (1000 Wh, `lower`-`upper` %) at `soc` behind healthy
    /// inverter 3.
    fn one_battery(lower: f32, upper: f32, soc: f32) -> Readings {
        let mut readings = battery(4, 1000.0, lower, upper, soc);
        readings.push(healthy(3));
        readings
    }

    /// Batteries 4 (1000 Wh, 10-90 %) and 5 (2000 Wh, 20-100 %) at the given
    /// SoCs, behind healthy inverter 3.
    fn two_batteries(soc_4: f32, soc_5: f32) -> Readings {
        let mut readings = one_battery(10.0, 90.0, soc_4);
        readings.extend(battery(5, 2000.0, 20.0, 100.0, soc_5));
        readings
    }

    /// Evaluates `expr` against `readings`; later readings of a key replace
    /// earlier ones.
    fn evaluate(
        expr: &EngineFormula,
        readings: impl IntoIterator<Item = (Key, Option<f32>)>,
    ) -> Option<f32> {
        let mut values: HashMap<Key, Option<f32>> = readings.into_iter().collect();
        match expr.evaluate(&mut values).unwrap() {
            Reading::Known(value) => value,
            Reading::Unknown => panic!("every leaf must have a reading"),
        }
    }

    /// `readings` followed by `more`; [`evaluate`] lets a later reading of a
    /// key replace an earlier one.
    fn with_readings(
        mut readings: Readings,
        more: impl IntoIterator<Item = (Key, Option<f32>)>,
    ) -> Readings {
        readings.extend(more);
        readings
    }

    #[test]
    fn soc_weights_each_battery_by_its_usable_capacity() {
        let expr = soc(&[group(&[3], &[4, 5])]);
        let readings = with_readings(
            one_battery(10.0, 90.0, 50.0),
            battery(5, 2000.0, 50.0, 100.0, 100.0),
        );
        // Battery 4: usable 800 Wh, scaled SoC 50 %. Battery 5: usable 1000 Wh,
        // scaled SoC 100 %. (800 * 50 + 1000 * 100) / 1800, where weights of
        // 1000 and 2000 Wh would give 83.3 %.
        let value = evaluate(&expr, readings).unwrap();
        assert!((value - 1400.0 / 18.0).abs() < 1e-3, "{value}");
    }

    #[test]
    fn soc_of_full_batteries_does_not_round_above_100() {
        let expr = soc(&[group(&[3], &[4, 5])]);
        let readings = [
            battery(4, 1997.0, 10.0, 90.0, 90.0),
            battery(5, 10000.0, 20.0, 100.0, 100.0),
            vec![healthy(3)],
        ]
        .concat();
        // Without the clamp, f32 rounding gives 100.00001 for these batteries.
        assert_eq!(evaluate(&expr, readings), Some(100.0));
    }

    #[test]
    fn soc_scales_each_battery_to_its_bounds() {
        let expr = soc(&[group(&[3], &[4])]);
        assert_eq!(evaluate(&expr, one_battery(10.0, 90.0, 30.0)), Some(25.0));
    }

    #[test]
    fn soc_drops_a_battery_without_soc_from_the_weights_too() {
        let expr = soc(&[group(&[3], &[4, 5])]);
        let readings = with_readings(
            two_batteries(50.0, 100.0),
            [missing(Field::Value(MetricPb::BatterySocPct))],
        );
        assert_eq!(
            evaluate(&expr, readings),
            Some(100.0),
            "battery 4 must not stay in the weights"
        );
    }

    #[test]
    fn soc_drops_an_unhealthy_battery() {
        let expr = soc(&[group(&[3], &[4, 5])]);
        let readings = with_readings(two_batteries(50.0, 100.0), [unhealthy(4)]);
        assert_eq!(evaluate(&expr, readings), Some(100.0));
    }

    #[test]
    fn soc_needs_one_healthy_inverter_per_group() {
        let expr = soc(&[group(&[3, 6], &[4, 5])]);
        let one_of_two = with_readings(two_batteries(50.0, 100.0), [unhealthy(3), healthy(6)]);
        let value = evaluate(&expr, one_of_two).unwrap();
        assert!((value - 250.0 / 3.0).abs() < 1e-3, "{value}");
        let none_of_two = with_readings(two_batteries(50.0, 100.0), [unhealthy(3), unhealthy(6)]);
        assert_eq!(evaluate(&expr, none_of_two), None);
    }

    #[test]
    fn soc_clamps_a_reading_outside_the_bounds() {
        let expr = soc(&[group(&[3], &[4])]);
        assert_eq!(evaluate(&expr, one_battery(10.0, 90.0, 5.0)), Some(0.0));
        assert_eq!(evaluate(&expr, one_battery(10.0, 90.0, 95.0)), Some(100.0));
    }

    #[test]
    fn soc_gives_no_weight_to_a_battery_with_equal_or_inverted_bounds() {
        let expr = soc(&[group(&[3], &[4, 5])]);
        for (lower, upper) in [(50.0, 50.0), (90.0, 10.0)] {
            let readings = with_readings(
                two_batteries(50.0, 100.0),
                battery(5, 2000.0, lower, upper, 100.0),
            );
            assert_eq!(
                evaluate(&expr, readings),
                Some(50.0),
                "battery 5 bounds {lower}-{upper}"
            );
        }
    }

    #[test]
    fn soc_is_none_when_no_battery_counts() {
        let expr = soc(&[group(&[3], &[4])]);
        let unhealthy_inverter = with_readings(one_battery(10.0, 90.0, 50.0), [unhealthy(3)]);
        assert_eq!(evaluate(&expr, unhealthy_inverter), None);
        assert_eq!(evaluate(&expr, one_battery(50.0, 50.0, 50.0)), None);
        assert_eq!(evaluate(&soc(&[]), []), None);
    }

    #[test]
    fn usable_capacity_sums_the_bounded_share_of_each_battery() {
        let expr = usable_capacity(&[group(&[3], &[4, 5])]);
        assert_eq!(
            evaluate(&expr, two_batteries(50.0, 50.0)),
            Some(800.0 + 1600.0)
        );
    }

    #[test]
    fn usable_capacity_does_not_need_a_soc() {
        let expr = usable_capacity(&[group(&[3], &[4, 5])]);
        let readings = with_readings(
            two_batteries(50.0, 50.0),
            [missing(Field::Value(MetricPb::BatterySocPct))],
        );
        assert_eq!(evaluate(&expr, readings), Some(800.0 + 1600.0));
    }

    #[test]
    fn usable_capacity_skips_a_battery_with_a_missing_input() {
        let expr = usable_capacity(&[group(&[3], &[4, 5])]);
        for field in [
            Field::Value(MetricPb::BatteryCapacity),
            Field::LowerBound(MetricPb::BatterySocPct),
            Field::UpperBound(MetricPb::BatterySocPct),
        ] {
            let readings = with_readings(two_batteries(50.0, 50.0), [missing(field)]);
            assert_eq!(evaluate(&expr, readings), Some(1600.0), "{field} missing");
        }
    }

    #[test]
    fn usable_capacity_skips_an_unhealthy_battery() {
        let expr = usable_capacity(&[group(&[3], &[4, 5])]);
        let readings = with_readings(two_batteries(50.0, 50.0), [unhealthy(4)]);
        assert_eq!(evaluate(&expr, readings), Some(1600.0));
    }

    #[test]
    fn usable_capacity_needs_one_healthy_inverter_per_group() {
        let expr = usable_capacity(&[group(&[3], &[4]), group(&[6, 7], &[8])]);
        let readings = with_readings(
            one_battery(10.0, 90.0, 50.0),
            battery(8, 2000.0, 20.0, 100.0, 50.0),
        );

        let one_of_two = with_readings(readings.clone(), [healthy(6), unhealthy(7)]);
        assert_eq!(evaluate(&expr, one_of_two), Some(800.0 + 1600.0));

        let none_of_two = with_readings(readings, [unhealthy(6), unhealthy(7)]);
        assert_eq!(evaluate(&expr, none_of_two), Some(800.0));
    }

    #[test]
    fn usable_capacity_of_inverted_bounds_is_zero() {
        let expr = usable_capacity(&[group(&[3], &[4])]);
        assert_eq!(evaluate(&expr, one_battery(90.0, 10.0, 50.0)), Some(0.0));
    }

    #[test]
    fn usable_capacity_is_none_when_no_battery_counts() {
        let expr = usable_capacity(&[group(&[3], &[4])]);
        let readings = with_readings(
            one_battery(10.0, 90.0, 50.0),
            [missing(Field::Value(MetricPb::BatteryCapacity))],
        );
        assert_eq!(evaluate(&expr, readings), None);
        assert_eq!(evaluate(&usable_capacity(&[]), []), None);
    }
}
