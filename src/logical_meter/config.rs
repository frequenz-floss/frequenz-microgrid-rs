// License: MIT
// Copyright © 2025 Frequenz Energy-as-a-Service GmbH

//! This module defines the configuration for the logical meter.

use crate::Sample;
use crate::client::proto::common::metrics::Metric;
use chrono::TimeDelta;
use frequenz_microgrid_component_graph::ComponentGraphConfig;
use frequenz_resampling::ResamplingFunction;
use std::collections::HashMap;

pub struct LogicalMeterConfig {
    /// The resampling interval for the logical meter.
    pub(crate) resampling_interval: TimeDelta,
    /// Resampler function.
    pub(crate) resampling_function: Option<ResamplingFunction<f32, Sample<f32>>>,
    /// Resampler overrides.
    pub(crate) resampling_overrides: HashMap<Metric, ResamplingFunction<f32, Sample<f32>>>,
    /// The maximum age of samples to be considered for resampling, in number of
    /// intervals.
    pub(crate) max_age_in_intervals: u32,
    /// The number of unread resampling ticks in a row that drops the telemetry
    /// subscription of a component's metric. See
    /// [`Self::with_unsubscribe_after_unread_ticks`].
    pub(crate) unsubscribe_after_unread_ticks: u32,
    /// Configuration forwarded to the underlying [`ComponentGraph`][cg].
    /// Defaults to [`ComponentGraphConfig::default()`].
    ///
    /// [cg]: frequenz_microgrid_component_graph::ComponentGraph
    pub(crate) component_graph_config: ComponentGraphConfig,
}

impl LogicalMeterConfig {
    /// Creates a new `LogicalMeterConfig` with the given resampling interval.
    pub fn new(resampling_interval: TimeDelta) -> Self {
        Self {
            resampling_interval,
            resampling_function: None,
            resampling_overrides: HashMap::new(),
            max_age_in_intervals: 3,
            unsubscribe_after_unread_ticks: 3,
            component_graph_config: ComponentGraphConfig::default(),
        }
    }

    /// Sets the default resampling function.
    ///
    /// This function will be used for all metrics that do not have a specific
    /// override set. The SoC bounds and the component health that
    /// [`BatteryPool::capacity`](crate::BatteryPool::capacity) and
    /// [`BatteryPool::soc`](crate::BatteryPool::soc) read always resample with
    /// the last value seen.
    ///
    /// If no default resampling function is set, the logical meter will default
    /// to using the `Average` resampling function.
    pub fn with_default_resampling_function(
        mut self,
        function: ResamplingFunction<f32, Sample<f32>>,
    ) -> Self {
        self.resampling_function = Some(function);
        self
    }

    /// Sets a resampling function override for a specific metric.
    ///
    /// If this function is called multiple times for the same metric, the last
    /// function provided will be used.
    pub fn override_resampling_function<M: crate::metric::Metric>(
        mut self,
        function: ResamplingFunction<f32, Sample<f32>>,
    ) -> Self {
        self.resampling_overrides.insert(M::METRIC, function);

        self
    }

    /// Sets the maximum age of samples to be considered for resampling, in
    /// number of intervals.
    ///
    /// Must be at least 1.  If a smaller value is provided, it will be clamped
    /// to 1.
    ///
    /// If not set, the default value is 3.
    pub fn with_max_age_in_intervals(mut self, max_age_in_intervals: u32) -> Self {
        // Ensure that the maximum age is at least 1 interval.
        self.max_age_in_intervals = max_age_in_intervals.max(1);
        self
    }

    /// Sets when an unread component's telemetry subscription is dropped: on
    /// the `ticks`-th resampling tick in a row in which no formula reads it.
    /// With 3, a component that no formula reads on two ticks in a row is kept,
    /// and it is dropped on the third.
    ///
    /// A formula reads every component in its expression on every tick, except
    /// that a `COALESCE` reads a fallback only if the operands before it are
    /// missing, and stops at an operand whose value is not known yet.
    ///
    /// The count is kept per component and per value read from it: a metric, or
    /// a bound or health that a battery pool formula reads. So a metric that no
    /// formula reads is dropped even if a formula reads another metric of the
    /// component.
    ///
    /// One stream carries all metrics of a component, so dropping a metric
    /// closes the stream only if nothing else receives from it.
    ///
    /// A subscription that is still waiting for the client is always kept;
    /// counting starts once it is attached. The first tick after the wall clock
    /// jumps by more than one resampling interval is not counted: it neither
    /// adds to the count nor resets it.
    ///
    /// Must be at least 1; smaller values are clamped to 1. If not set, the
    /// default is 3.
    pub fn with_unsubscribe_after_unread_ticks(mut self, ticks: u32) -> Self {
        self.unsubscribe_after_unread_ticks = ticks.max(1);
        self
    }

    /// Sets the [`ComponentGraphConfig`] forwarded to the underlying graph when
    /// [`LogicalMeterHandle::try_new`][lm] (and therefore
    /// [`Microgrid::try_new`][mg]) builds it. If not set, the graph crate's
    /// `Default::default()` is used.
    ///
    /// [lm]: crate::LogicalMeterHandle::try_new
    /// [mg]: crate::Microgrid::try_new
    pub fn with_component_graph_config(mut self, config: ComponentGraphConfig) -> Self {
        self.component_graph_config = config;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_max_age_and_unread_ticks_are_clamped_to_one() {
        let config = LogicalMeterConfig::new(TimeDelta::try_seconds(1).unwrap())
            .with_max_age_in_intervals(0)
            .with_unsubscribe_after_unread_ticks(0);
        assert_eq!(config.max_age_in_intervals, 1);
        assert_eq!(config.unsubscribe_after_unread_ticks, 1);
    }
}
