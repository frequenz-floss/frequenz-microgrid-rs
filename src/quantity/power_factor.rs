// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! The power factor quantity and its sign conventions.
//!
//! A [`PowerFactor`] is the ratio of active power `P` to apparent power. Its
//! magnitude is `|P| / SQRT(P² + Q²)`, where `Q` is the reactive power, and its
//! sign convention `C` says what the sign means. `P` and `Q` follow the passive
//! sign convention: positive `P` is consumed, and positive `Q` is inductive.

use std::marker::PhantomData;

use super::{BaseValue, Percentage, Quantity, format_float};

/// A power factor: the ratio of active power to apparent power, typically from
/// -1 to 1.
///
/// The sign convention `C` says what the sign means: [`ActivePowerDirection`]
/// or [`LeadLag`].
#[derive(Clone, Copy, Default, PartialEq)]
pub struct PowerFactor<C: SignConvention> {
    value: f32,
    _sign_convention: PhantomData<C>,
}

/// What the sign of a [`PowerFactor`] means. Implemented by the types in this
/// module only.
#[expect(private_bounds)]
pub trait SignConvention:
    HasSignConventionKind + Clone + Copy + std::fmt::Debug + Default + PartialEq + Send + Sync + 'static
{
}

/// How a sign convention signs a power factor.
pub(crate) enum SignConventionKind {
    /// The sign of the active power.
    ActivePowerDirection,
    /// Positive while the active and reactive power have the same sign,
    /// negative while their signs differ, and 1 while the reactive power is
    /// zero and the active power is not.
    LeadLag,
}

/// Gives a sign convention its kind. Being crate-private, it also seals
/// [`SignConvention`].
pub(crate) trait HasSignConventionKind {
    const SIGN_CONVENTION_KIND: SignConventionKind;
}

/// A power factor with the sign of the active power: positive while the active
/// power is positive, negative while it is negative.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ActivePowerDirection;

impl HasSignConventionKind for ActivePowerDirection {
    const SIGN_CONVENTION_KIND: SignConventionKind = SignConventionKind::ActivePowerDirection;
}

impl SignConvention for ActivePowerDirection {}

/// A power factor that is positive while the active and reactive power have the
/// same sign, negative while their signs differ, 0 while the active power is
/// zero and the reactive power is not, and 1 while the reactive power is zero
/// and the active power is not.
///
/// Four-quadrant meters call same signs lagging and different signs leading,
/// judging the current in the direction of the active power.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LeadLag;

impl HasSignConventionKind for LeadLag {
    const SIGN_CONVENTION_KIND: SignConventionKind = SignConventionKind::LeadLag;
}

impl SignConvention for LeadLag {}

impl<C: SignConvention> PowerFactor<C> {
    /// A power factor of `value`. Values outside -1 to 1 are kept as they are.
    pub const fn from_ratio(value: f32) -> Self {
        Self {
            value,
            _sign_convention: PhantomData,
        }
    }

    pub const fn as_ratio(&self) -> f32 {
        self.value
    }

    pub const fn abs(self) -> Self {
        Self::from_ratio(self.value.abs())
    }

    pub const fn floor(self) -> Self {
        Self::from_ratio(self.value.floor())
    }

    pub const fn ceil(self) -> Self {
        Self::from_ratio(self.value.ceil())
    }

    pub const fn round(self) -> Self {
        Self::from_ratio(self.value.round())
    }

    pub const fn trunc(self) -> Self {
        Self::from_ratio(self.value.trunc())
    }

    pub const fn fract(self) -> Self {
        Self::from_ratio(self.value.fract())
    }

    pub const fn is_nan(self) -> bool {
        self.value.is_nan()
    }

    pub const fn is_infinite(self) -> bool {
        self.value.is_infinite()
    }

    pub const fn min(self, other: Self) -> Self {
        Self::from_ratio(self.value.min(other.value))
    }

    pub const fn max(self, other: Self) -> Self {
        Self::from_ratio(self.value.max(other.value))
    }

    fn map(self, f: impl FnOnce(f32) -> f32) -> Self {
        Self::from_ratio(f(self.value))
    }
}

impl<C: SignConvention> std::fmt::Debug for PowerFactor<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("PowerFactor")
            .field("value", &self.value)
            .finish()
    }
}

impl<C: SignConvention> std::fmt::Display for PowerFactor<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let precision = f.precision().unwrap_or(3);
        write!(f, "{}", format_float(self.value, precision))
    }
}

impl<C: SignConvention> std::ops::Add for PowerFactor<C> {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        self.map(|value| value + rhs.value)
    }
}

impl<C: SignConvention> std::ops::Sub for PowerFactor<C> {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self::Output {
        self.map(|value| value - rhs.value)
    }
}

impl<C: SignConvention> std::ops::Mul<Percentage> for PowerFactor<C> {
    type Output = Self;

    fn mul(self, rhs: Percentage) -> Self::Output {
        self.map(|value| value * rhs.as_fraction())
    }
}

impl<C: SignConvention> std::ops::Mul<f32> for PowerFactor<C> {
    type Output = Self;

    fn mul(self, rhs: f32) -> Self::Output {
        self.map(|value| value * rhs)
    }
}

impl<C: SignConvention> std::ops::Div<f32> for PowerFactor<C> {
    type Output = Self;

    fn div(self, rhs: f32) -> Self::Output {
        self.map(|value| value / rhs)
    }
}

impl<C: SignConvention> std::ops::Div for PowerFactor<C> {
    type Output = f32;

    fn div(self, rhs: Self) -> Self::Output {
        self.value / rhs.value
    }
}

impl<C: SignConvention> PartialOrd for PowerFactor<C> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.value.partial_cmp(&other.value)
    }
}

impl<C: SignConvention> BaseValue for PowerFactor<C> {
    fn base_value(self) -> f32 {
        self.value
    }

    fn from_base_value(value: f32) -> Self {
        Self::from_ratio(value)
    }
}

impl<C: SignConvention> Quantity for PowerFactor<C> {
    const MIN: Self = Self::from_ratio(f32::MIN);
    const MAX: Self = Self::from_ratio(f32::MAX);

    fn abs(self) -> Self {
        self.abs()
    }

    fn floor(self) -> Self {
        self.floor()
    }

    fn ceil(self) -> Self {
        self.ceil()
    }

    fn round(self) -> Self {
        self.round()
    }

    fn trunc(self) -> Self {
        self.trunc()
    }

    fn fract(self) -> Self {
        self.fract()
    }

    fn is_nan(self) -> bool {
        self.is_nan()
    }

    fn is_infinite(self) -> bool {
        self.is_infinite()
    }

    fn min(self, other: Self) -> Self {
        self.min(other)
    }

    fn max(self, other: Self) -> Self {
        self.max(other)
    }
}

#[cfg(test)]
mod tests {
    use super::{ActivePowerDirection, PowerFactor};
    use crate::quantity::{BaseValue as _, Percentage, Quantity};

    type Pf = PowerFactor<ActivePowerDirection>;

    // Every operation below is exact in `f32`, so each result is its expected
    // literal rounded to `f32`, and the checks can be exact.

    #[test]
    fn test_power_factor() {
        let pf = Pf::from_ratio(-0.95);
        assert_eq!(pf.as_ratio(), -0.95);
        assert_eq!(pf.abs().as_ratio(), 0.95);
        assert!(pf < Pf::from_ratio(0.5));
        assert_eq!((pf * Percentage::from_percentage(50.0)).as_ratio(), -0.475);
        assert_eq!(pf / Pf::from_ratio(0.5), -1.9);
    }

    #[test]
    fn test_power_factor_operators() {
        let pf = Pf::from_ratio;
        assert_eq!((pf(0.5) + pf(0.25)).as_ratio(), 0.75);
        assert_eq!((pf(0.5) - pf(0.25)).as_ratio(), 0.25);
        assert_eq!((pf(0.5) * 3.0).as_ratio(), 1.5);
        assert_eq!((pf(0.5) / 4.0).as_ratio(), 0.125);
        assert_eq!(Pf::from_base_value(0.3), pf(0.3));
        assert!(Pf::MIN < pf(-1.0) && pf(1.0) < Pf::MAX);
        assert_eq!(format!("{:?}", pf(0.5)), "PowerFactor { value: 0.5 }");
    }

    /// The `Quantity` methods, called through the trait so that they, and not
    /// the inherent methods of the same names, are tested. The inputs tell
    /// `floor`, `ceil`, `round` and `trunc` apart.
    #[test]
    fn test_power_factor_quantity_methods() {
        let pf = Pf::from_ratio;
        assert_eq!(Quantity::abs(pf(-0.6)).as_ratio(), 0.6);
        assert_eq!(Quantity::min(pf(0.5), pf(-0.25)).as_ratio(), -0.25);
        assert_eq!(Quantity::max(pf(0.5), pf(-0.25)).as_ratio(), 0.5);
        assert_eq!(Quantity::floor(pf(-0.4)).as_ratio(), -1.0);
        assert_eq!(Quantity::ceil(pf(0.4)).as_ratio(), 1.0);
        assert_eq!(Quantity::round(pf(0.6)).as_ratio(), 1.0);
        assert_eq!(Quantity::round(pf(-0.6)).as_ratio(), -1.0);
        assert_eq!(Quantity::trunc(pf(1.6)).as_ratio(), 1.0);
        assert_eq!(Quantity::trunc(pf(-1.6)).as_ratio(), -1.0);
        assert_eq!(Quantity::fract(pf(1.25)).as_ratio(), 0.25);
        assert!(Quantity::is_nan(pf(f32::NAN)) && !Quantity::is_infinite(pf(f32::NAN)));
        assert!(Quantity::is_infinite(pf(f32::INFINITY)) && !Quantity::is_nan(pf(f32::INFINITY)));
    }

    #[test]
    fn test_power_factor_formatting() {
        assert_eq!(Pf::from_ratio(0.95).to_string(), "0.95");
        assert_eq!(Pf::from_ratio(-1.0).to_string(), "-1");
        assert_eq!(format!("{:.1}", Pf::from_ratio(0.96)), "1");
        assert_eq!(Pf::from_ratio(0.9512).to_string(), "0.951");
    }
}
