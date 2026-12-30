// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! [`Grid`]: formulas for the flow through the grid connection point, and its
//! rated fuse current.

use crate::{
    Error, Formula, LogicalMeterHandle,
    client::{ElectricalComponent, ElectricalComponentCategory},
    logical_meter::formula::EngineFormula,
    metric,
    quantity::{
        Current, Power, PowerFactor, ReactivePower,
        power_factor::{SignConvention, SignConventionKind},
    },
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

    /// Returns a formula for the power factor at the grid connection point, in
    /// the sign convention `C`. Its magnitude is `|P| / SQRT(P² + Q²)`, from
    /// [`Self::power`] `P` and [`Self::reactive_power`] `Q`.
    ///
    /// With [`ActivePowerDirection`], the convention of IEC meters, the power
    /// factor is positive while the microgrid draws power from the grid and
    /// negative while it feeds power in. Whether the current leads or lags is
    /// not in the value: read it from the sign of `Q` (see
    /// [`Self::reactive_power`]).
    ///
    /// With [`LeadLag`], the power factor is positive while `P` and `Q` have
    /// the same sign, negative while their signs differ, 0 while `P` is zero
    /// and `Q` is not, and 1 while `Q` is zero and `P` is not. Same signs are
    /// what four-quadrant meters call lagging: the microgrid draws both powers,
    /// like an inductive load, or feeds both in, like an over-excited
    /// generator.
    ///
    /// There, lagging refers to the current in the direction of the active
    /// power: into the microgrid while it draws power, out of it while it feeds
    /// power in. While it feeds power in, that is the opposite of what the sign
    /// of `Q` says about the current flowing into the microgrid. Some meters
    /// sign the power factor this way in their IEEE mode; others sign it by the
    /// reactive power alone.
    ///
    /// `P` and `Q` are resampled before the division. Unless the logical meter
    /// is configured with another resampling function for them, they are
    /// averaged, and each value is the power factor of the average flow over
    /// the last [`max_age_in_intervals`] resampling intervals.
    ///
    /// The power factor is computed from `P` and `Q` only: a meter's own
    /// power-factor metric is not read, and distortion power, which that metric
    /// may include, is not counted. With several meters at the grid connection
    /// point, it is the power factor of their summed flow.
    ///
    /// The grid formulas can fall back from a meter to the components behind
    /// it, and can count a component with no value as 0, for each power
    /// separately. `P` and `Q` can then come from different components, or one
    /// of them can be a stand-in 0, so the power factor can be wrong.
    ///
    /// The formula emits `None` while `P` or `Q` is `None` or [not known yet],
    /// while both are zero, and while `P² + Q²` rounds to zero or overflows
    /// `f32`. While `|P|` and `|Q|` are both below about 1e-19, rounding can
    /// make the value inaccurate.
    ///
    /// [`ActivePowerDirection`]: crate::quantity::power_factor::ActivePowerDirection
    /// [`LeadLag`]: crate::quantity::power_factor::LeadLag
    /// [`max_age_in_intervals`]: crate::LogicalMeterConfig::with_max_age_in_intervals
    /// [not known yet]: Formula#values-that-are-not-known-yet
    pub fn power_factor<C: SignConvention>(&self) -> Result<Formula<PowerFactor<C>>, Error> {
        Ok(self
            .power()?
            .combine_into(self.reactive_power()?, power_factor_expression::<C>))
    }

    /// Returns the rated fuse current of the grid connection point.
    ///
    /// This is the highest current that the fuse is designed to carry
    /// safely under normal operating conditions. It applies to each of the
    /// three phases on its own, for current flowing in or out.
    ///
    /// Returns 0 A if the API reports a rating of 0, or no rating. The API
    /// does not distinguish the two.
    ///
    /// There is always exactly one grid connection point to read: a
    /// [`Microgrid`](crate::Microgrid) can't be created while the API
    /// reports none, or more than one.
    pub fn rated_fuse_current(&self) -> Current {
        self.logical_meter
            .graph()
            .components()
            .find(|component| {
                component.category() == ElectricalComponentCategory::GridConnectionPoint
            })
            .and_then(ElectricalComponent::rated_fuse_current)
            .unwrap_or_default()
    }
}

/// Builds the power factor of `p` and `q` in the convention `C`. Adding 0 turns
/// a -0.0 result into 0.0, so a zero power factor never displays as -0.
fn power_factor_expression<C: SignConvention>(p: EngineFormula, q: EngineFormula) -> EngineFormula {
    let power_factor = match C::SIGN_CONVENTION_KIND {
        SignConventionKind::ActivePowerDirection => active_power_direction_expression(p, q),
        SignConventionKind::LeadLag => lead_lag_expression(p, q),
    };
    power_factor + EngineFormula::Constant(Some(0.0))
}

/// Builds the power factor with the sign of the active power,
/// `p / SQRT(p² + q²)`, clamped to -1 to 1.
///
/// Where `p² + q²` is subnormal (`SQRT(p² + q²)` below about 1.1e-19), rounding
/// can make the unclamped ratio inaccurate and put it outside -1 to 1. Where
/// `p² + q²` rounds to 0, the result is `None`, as for `p = q = 0`.
fn active_power_direction_expression(p: EngineFormula, q: EngineFormula) -> EngineFormula {
    let apparent = (p.clone() * p.clone() + q.clone() * q).sqrt();
    (p / apparent)
        .max(EngineFormula::Constant(Some(-1.0)))
        .min(EngineFormula::Constant(Some(1.0)))
}

/// Builds the lead/lag power factor: the one with the sign of the active power
/// times the sign of `q`, so it has the sign of `p × q`, and 1 at `q = 0` with
/// `p ≠ 0`.
fn lead_lag_expression(p: EngineFormula, q: EngineFormula) -> EngineFormula {
    // `x / MAX(x, -x)` is exactly 1 or -1 for any finite `x` other than 0.
    let sign = |x: &EngineFormula| x.clone() / x.clone().max(-x.clone());
    // At `q = 0`, `sign(q)` is 0 / 0 and has no value, so the sign of `p` takes
    // its place: the active-power-direction value times its own sign is its
    // magnitude.
    let lead_lag = sign(&q).coalesce(sign(&p));
    active_power_direction_expression(p, q) * lead_lag
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::proto::common::metrics::Metric as MetricPb;
    use crate::client::test_utils::MockComponent;
    use crate::logical_meter::formula::{Field, leaf};
    use crate::microgrid::test_utils::{evaluate, handles, key, last_sample};
    use crate::quantity::power_factor::{ActivePowerDirection, LeadLag};

    /// Evaluates the power factor expression of the convention `C` with `p`
    /// and `q` as component 2's active and reactive power.
    fn evaluate_power_factor<C: SignConvention>(p: Option<f32>, q: Option<f32>) -> Option<f32> {
        let active = Field::Value(MetricPb::AcPowerActive);
        let reactive = Field::Value(MetricPb::AcPowerReactive);
        evaluate(
            &power_factor_expression::<C>(leaf(2, active), leaf(2, reactive)),
            [(key(2, active), p), (key(2, reactive), q)],
        )
    }

    #[test]
    fn active_power_direction_takes_the_sign_of_active_power() {
        for (p, q, pf) in [
            (3000.0, 4000.0, 0.6),
            (3000.0, -4000.0, 0.6),
            (-3000.0, 4000.0, -0.6),
            (-3000.0, -4000.0, -0.6),
        ] {
            assert_eq!(
                evaluate_power_factor::<ActivePowerDirection>(Some(p), Some(q)),
                Some(pf),
                "{p} {q}"
            );
        }
    }

    #[test]
    fn active_power_direction_is_signed_one_at_zero_reactive_power() {
        // At 4.5e-23, `p²` is subnormal and the unclamped ratio is about 1.2.
        for p in [4.5e-23, 1e-3, 0.1, 7.0, 1234.5, 3.3e6] {
            for (p, pf) in [(p, 1.0), (-p, -1.0)] {
                assert_eq!(
                    evaluate_power_factor::<ActivePowerDirection>(Some(p), Some(0.0)),
                    Some(pf),
                    "{p}"
                );
            }
        }
    }

    #[test]
    fn active_power_direction_is_zero_at_zero_active_power() {
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(Some(0.0), Some(500.0)),
            Some(0.0)
        );
    }

    #[test]
    fn active_power_direction_is_none_when_both_powers_are_zero() {
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(Some(0.0), Some(0.0)),
            None
        );
    }

    #[test]
    fn active_power_direction_is_none_when_the_squared_powers_round_to_zero() {
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(Some(1e-23), Some(0.0)),
            None
        );
    }

    #[test]
    fn active_power_direction_is_none_when_the_squared_powers_overflow() {
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(Some(3e19), Some(0.0)),
            None
        );
    }

    #[test]
    fn zero_power_factor_is_never_negative_zero() {
        let pf = evaluate_power_factor::<ActivePowerDirection>(Some(-0.0), Some(500.0));
        assert_eq!(pf.map(f32::is_sign_negative), Some(false));
    }

    #[test]
    fn active_power_direction_is_none_when_either_power_is_missing() {
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(None, Some(500.0)),
            None
        );
        assert_eq!(
            evaluate_power_factor::<ActivePowerDirection>(Some(500.0), None),
            None
        );
    }

    #[test]
    fn lead_lag_has_the_sign_of_p_times_q() {
        for (p, q, pf) in [
            (3000.0, 4000.0, 0.6),
            (3000.0, -4000.0, -0.6),
            (-3000.0, 4000.0, -0.6),
            (-3000.0, -4000.0, 0.6),
            (1234.5, 0.0, 1.0),
            (-1234.5, 0.0, 1.0),
            (0.0, 500.0, 0.0),
            (0.0, -500.0, 0.0),
        ] {
            let lead_lag = evaluate_power_factor::<LeadLag>(Some(p), Some(q));
            assert_eq!(lead_lag, Some(pf), "{p} {q}");
        }
    }

    #[test]
    fn lead_lag_takes_the_sign_of_tiny_reactive_power() {
        // `q²` rounds to 0 here, so a sign computed through `SQRT(q²)` would be
        // lost.
        let lead_lag = evaluate_power_factor::<LeadLag>(Some(1000.0), Some(-1e-23));
        assert_eq!(lead_lag, Some(-1.0));
    }

    #[test]
    fn lead_lag_is_none_when_a_power_is_missing_or_both_are_zero() {
        for (p, q) in [
            (Some(0.0), Some(0.0)),
            (None, Some(500.0)),
            (Some(500.0), None),
        ] {
            let lead_lag = evaluate_power_factor::<LeadLag>(p, q);
            assert_eq!(lead_lag, None, "{p:?} {q:?}");
        }
    }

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
    async fn power_factor_of_two_meters_is_that_of_their_summed_flow() {
        // The meters' own power factors are 0.97 and -0.32; their summed flow
        // has 0.6.
        let grid = two_meter_grid().await;
        let sample = last_sample(grid.power_factor::<ActivePowerDirection>().unwrap(), 4).await;
        assert_eq!(sample.value().map(|pf| pf.as_ratio()), Some(0.6));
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

    #[tokio::test(start_paused = true)]
    async fn power_factor_conventions_differ_while_feeding_both_powers_in() {
        let graph = MockComponent::grid(1).with_children(vec![
            MockComponent::meter(2)
                .with_power(vec![-3000.0; 10])
                .with_reactive_power(vec![-4000.0; 10]),
        ]);
        let grid = Grid::new(handles(graph).await.1);
        let direction = last_sample(grid.power_factor::<ActivePowerDirection>().unwrap(), 4).await;
        let lead_lag = last_sample(grid.power_factor::<LeadLag>().unwrap(), 4).await;
        assert_eq!(direction.value().map(|pf| pf.as_ratio()), Some(-0.6));
        assert_eq!(lead_lag.value().map(|pf| pf.as_ratio()), Some(0.6));
    }

    #[tokio::test]
    async fn rated_fuse_current_reads_the_grid_connection_points_rating() {
        let graph = MockComponent::grid(1)
            .with_rated_fuse_current(500)
            .with_children(vec![MockComponent::meter(2)]);
        let grid = Grid::new(handles(graph).await.1);
        assert_eq!(grid.rated_fuse_current().as_amperes(), 500.0);
    }

    #[tokio::test]
    async fn rated_fuse_current_is_zero_without_a_rating() {
        let graph = MockComponent::grid(1).with_children(vec![MockComponent::meter(2)]);
        let grid = Grid::new(handles(graph).await.1);
        assert_eq!(grid.rated_fuse_current().as_amperes(), 0.0);
    }
}
