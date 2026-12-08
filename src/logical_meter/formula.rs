// License: MIT
// Copyright © 2025 Frequenz Energy-as-a-Service GmbH

//! Composable formulas over component metrics.
//!
//! A [`Formula`] is a typed wrapper around a formula-engine expression whose
//! component leaves are [`Key`]s. Composing formulas only builds the
//! expression; [`Formula::subscribe`] hands it to the logical meter,
//! which evaluates it once per resampling tick.

use std::marker::PhantomData;

use chrono::{DateTime, Utc};
use frequenz_microgrid_formula_engine as engine;
use tokio::sync::{broadcast, mpsc};

use crate::health::HealthyStates;
use crate::{
    Error, Sample,
    client::proto::common::metrics::Metric as MetricPb,
    logical_meter::logical_meter_actor::{FormulaSink, Instruction},
    quantity::{Percentage, Quantity},
};

/// Capacity of the per-subscriber broadcast channel carrying a formula's
/// samples.
const FORMULA_STREAM_CHANNEL_CAPACITY: usize = 100;

/// What a formula leaf reads from a component.
///
/// Bound and health leaves resample with the last value seen. The configured
/// resampling functions apply to metric values only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Field {
    /// The value of the component's sample of the metric.
    Value(MetricPb),
    /// The lower limit of the first bounds entry of the metric's sample.
    LowerBound(MetricPb),
    /// The upper limit of the first bounds entry of the metric's sample.
    UpperBound(MetricPb),
    /// 1 while [`is_healthy`](crate::health::is_healthy) accepts the
    /// component's latest message with these healthy states. `None` otherwise,
    /// and once no message has come for `max_age_in_intervals` intervals.
    Health(HealthyStates),
}

impl std::fmt::Display for Field {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Field::Value(metric) => f.write_str(metric_name(*metric)),
            Field::LowerBound(metric) => write!(f, "{}.lower", metric_name(*metric)),
            Field::UpperBound(metric) => write!(f, "{}.upper", metric_name(*metric)),
            Field::Health(states) => write!(f, "HEALTH({states})"),
        }
    }
}

/// The metric's proto name without its `METRIC_` prefix.
fn metric_name(metric: MetricPb) -> &'static str {
    let name = metric.as_str_name();
    name.strip_prefix("METRIC_").unwrap_or(name)
}

/// A component leaf of a formula expression: one field on one component.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Key {
    /// The component's id.
    pub component_id: u64,
    /// What is read from the component.
    pub field: Field,
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.component_id, self.field)
    }
}

/// A formula engine expression over this crate's leaf keys.
pub(crate) type EngineFormula = engine::Formula<f32, Key>;

/// A leaf of an expression, reading `field` of the given component.
pub(crate) fn leaf(component_id: u64, field: Field) -> EngineFormula {
    EngineFormula::Component(Key {
        component_id,
        field,
    })
}

/// A formula over component metrics, evaluated by the logical meter once per
/// resampling tick.
///
/// Formulas compose with `+`, `-`, `* f32`, `/ f32`, `* Percentage`,
/// [`coalesce`](Self::coalesce), [`min`](Self::min), [`max`](Self::max) and
/// [`avg`](Self::avg). Composition never fails and never subscribes; only
/// [`subscribe`](Self::subscribe) does.
///
/// All formulas in one expression must come from the same logical meter, that
/// is one [`LogicalMeterHandle`](crate::LogicalMeterHandle) or its clones;
/// otherwise [`subscribe`](Self::subscribe) fails.
///
/// # Values that are not known yet
///
/// A component's value is not known:
///
/// - until its subscription completes;
/// - on the first tick after that, unless a message from the component has
///   arrived by then. A message whose sample of the metric is for a later tick
///   does not count;
/// - on the first tick after the wall clock jumps by more than one resampling
///   interval, except in rare cases where the component's data arrives while
///   the logical meter processes that tick;
/// - ever, if the subscription failed because the microgrid client stopped.
///
/// This is not the same as a missing value. A formula that reads a component
/// whose value is not known yet emits `None`, and [`coalesce`](Self::coalesce)
/// does not move past it.
#[derive(Clone)]
pub struct Formula<Q: Quantity> {
    engine_formula: EngineFormula,
    /// The logical meter that evaluates this formula; `None` when its operands
    /// come from different logical meters.
    instructions_tx: Option<mpsc::Sender<Instruction>>,
    _quantity: PhantomData<Q>,
}

/// Something a formula can be combined with: another formula of the same
/// quantity, or a constant.
pub enum FormulaOperand<Q: Quantity> {
    /// Another formula.
    Formula(Formula<Q>),
    /// A constant value.
    Constant(Q),
}

impl<Q: Quantity> From<Formula<Q>> for FormulaOperand<Q> {
    fn from(formula: Formula<Q>) -> Self {
        FormulaOperand::Formula(formula)
    }
}

impl<Q: Quantity> From<Q> for FormulaOperand<Q> {
    fn from(value: Q) -> Self {
        FormulaOperand::Constant(value)
    }
}

/// The logical meter both formulas share; `None` when either has none, or they
/// have different ones.
fn shared_logical_meter(
    ours: Option<mpsc::Sender<Instruction>>,
    theirs: &Option<mpsc::Sender<Instruction>>,
) -> Option<mpsc::Sender<Instruction>> {
    ours.filter(|ours| {
        theirs
            .as_ref()
            .is_some_and(|theirs| ours.same_channel(theirs))
    })
}

impl<Q: Quantity> Formula<Q> {
    pub(crate) fn new(
        engine_formula: EngineFormula,
        instructions_tx: mpsc::Sender<Instruction>,
    ) -> Self {
        Self {
            engine_formula,
            instructions_tx: Some(instructions_tx),
            _quantity: PhantomData,
        }
    }

    /// The expression this formula evaluates.
    #[cfg(test)]
    pub(crate) fn engine_formula(&self) -> &EngineFormula {
        &self.engine_formula
    }

    /// A formula of `R` that `build` makes from this formula's expression and
    /// `other`'s, for quantities the operators can't combine. `build` must give
    /// an expression in `R`'s base unit. As with the operators, `subscribe()`
    /// fails when the two come from different logical meters.
    #[cfg_attr(not(test), allow(dead_code, reason = "used in the following commit"))]
    pub(crate) fn combine_into<Q2: Quantity, R: Quantity>(
        self,
        other: Formula<Q2>,
        build: impl FnOnce(EngineFormula, EngineFormula) -> EngineFormula,
    ) -> Formula<R> {
        let instructions_tx = shared_logical_meter(self.instructions_tx, &other.instructions_tx);
        Formula {
            engine_formula: build(self.engine_formula, other.engine_formula),
            instructions_tx,
            _quantity: PhantomData,
        }
    }

    fn map(self, f: impl FnOnce(EngineFormula) -> EngineFormula) -> Self {
        Self {
            engine_formula: f(self.engine_formula),
            ..self
        }
    }

    /// Returns the operand's expression. A formula operand from another logical
    /// meter, or one that already mixes meters, clears this formula's logical
    /// meter, so `subscribe()` fails.
    fn take_operand(&mut self, operand: impl Into<FormulaOperand<Q>>) -> EngineFormula {
        match operand.into() {
            FormulaOperand::Formula(formula) => {
                self.instructions_tx =
                    shared_logical_meter(self.instructions_tx.take(), &formula.instructions_tx);
                formula.engine_formula
            }
            FormulaOperand::Constant(value) => engine::Formula::Constant(Some(value.base_value())),
        }
    }

    fn combine(
        mut self,
        other: impl Into<FormulaOperand<Q>>,
        build: impl FnOnce(EngineFormula, EngineFormula) -> EngineFormula,
    ) -> Self {
        let rhs = self.take_operand(other);
        self.map(|lhs| build(lhs, rhs))
    }

    /// `COALESCE(self, other)`: the first operand with a value. It moves past
    /// an operand whose value is missing, but not past one whose value is [not
    /// known yet](Self#values-that-are-not-known-yet). The sample is then
    /// `None` for as long as that value is not known.
    pub fn coalesce(self, other: impl Into<FormulaOperand<Q>>) -> Self {
        self.combine(other, engine::Formula::coalesce)
    }

    /// `MIN(self, other)`. An operand with no value makes the sample `None`,
    /// whether its value is missing or [not known
    /// yet](Self#values-that-are-not-known-yet).
    pub fn min(self, other: impl Into<FormulaOperand<Q>>) -> Self {
        self.combine(other, engine::Formula::min)
    }

    /// `MAX(self, other)`. An operand with no value makes the sample `None`,
    /// whether its value is missing or [not known
    /// yet](Self#values-that-are-not-known-yet).
    pub fn max(self, other: impl Into<FormulaOperand<Q>>) -> Self {
        self.combine(other, engine::Formula::max)
    }

    /// `AVG(self, others...)`. Operands with a missing value are skipped; the
    /// sample is `None` when no operand has a value. An operand whose value is
    /// [not known yet](Self#values-that-are-not-known-yet) also makes the
    /// sample `None`.
    pub fn avg(mut self, others: Vec<impl Into<FormulaOperand<Q>>>) -> Self {
        let others: Vec<_> = others
            .into_iter()
            .map(|other| self.take_operand(other))
            .collect();
        self.map(|lhs| lhs.avg(others))
    }
}

impl<Q: Quantity + 'static> Formula<Q> {
    /// Starts streaming this formula's samples.
    ///
    /// Each call gets its own channel. Formulas with the same expression share
    /// one evaluation in the logical meter.
    ///
    /// The first samples can be `None`. Components are subscribed after this
    /// call returns, and only when the formula reads them: for example, a
    /// [`coalesce`](Self::coalesce) fallback only once the operands before it
    /// are missing.
    ///
    /// Fails if the formula combines formulas from different logical meters.
    pub async fn subscribe(&self) -> Result<broadcast::Receiver<Sample<Q>>, Error> {
        let Some(instructions_tx) = &self.instructions_tx else {
            return Err(Error::formula_engine_error(
                "A formula cannot combine formulas from different logical meters",
            ));
        };
        let (tx, rx) = broadcast::channel(FORMULA_STREAM_CHANNEL_CAPACITY);
        instructions_tx
            .send(Instruction::SubscribeFormula {
                engine_formula: self.engine_formula.clone(),
                sink: Box::new(QuantitySink { tx }),
            })
            .await
            .map_err(|e| Error::connection_failure(format!("Could not send instruction: {e}")))?;
        Ok(rx)
    }
}

impl<Q: Quantity, R: Into<FormulaOperand<Q>>> std::ops::Add<R> for Formula<Q> {
    type Output = Self;

    fn add(self, rhs: R) -> Self {
        self.combine(rhs, |lhs, rhs| lhs + rhs)
    }
}

impl<Q: Quantity, R: Into<FormulaOperand<Q>>> std::ops::Sub<R> for Formula<Q> {
    type Output = Self;

    fn sub(self, rhs: R) -> Self {
        self.combine(rhs, |lhs, rhs| lhs - rhs)
    }
}

impl<Q: Quantity> std::ops::Mul<f32> for Formula<Q> {
    type Output = Self;

    fn mul(self, rhs: f32) -> Self {
        self.map(|lhs| lhs * engine::Formula::Constant(Some(rhs)))
    }
}

impl<Q: Quantity> std::ops::Div<f32> for Formula<Q> {
    type Output = Self;

    fn div(self, rhs: f32) -> Self {
        self.map(|lhs| lhs / engine::Formula::Constant(Some(rhs)))
    }
}

impl<Q: Quantity> std::ops::Mul<Percentage> for Formula<Q> {
    type Output = Self;

    fn mul(self, rhs: Percentage) -> Self {
        self * rhs.as_fraction()
    }
}

impl<Q: Quantity> std::fmt::Display for Formula<Q> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.engine_formula.fmt(f)
    }
}

/// Delivers evaluated values to one subscriber as typed samples.
struct QuantitySink<Q: Quantity> {
    tx: broadcast::Sender<Sample<Q>>,
}

impl<Q: Quantity + 'static> FormulaSink for QuantitySink<Q> {
    fn send(&self, timestamp: DateTime<Utc>, value: Option<f32>) -> bool {
        self.tx
            .send(Sample::new(timestamp, value.map(Q::from_base_value)))
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::{Field, Key};
    use crate::client::proto::common::metrics::Metric as MetricPb;
    use crate::health::HealthyStates;

    #[test]
    fn key_renders_the_component_and_what_it_reads() {
        let key = |field| Key {
            component_id: 5,
            field,
        };
        let soc = MetricPb::BatterySocPct;
        assert_eq!(key(Field::Value(soc)).to_string(), "5:BATTERY_SOC_PCT");
        assert_eq!(
            key(Field::LowerBound(soc)).to_string(),
            "5:BATTERY_SOC_PCT.lower"
        );
        assert_eq!(
            key(Field::UpperBound(soc)).to_string(),
            "5:BATTERY_SOC_PCT.upper"
        );
        assert_eq!(
            key(Field::Health(HealthyStates::BatteryPool)).to_string(),
            "5:HEALTH(BATTERY_POOL)"
        );
    }
}
