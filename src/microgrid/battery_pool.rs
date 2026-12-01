// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! Representation of a pool of batteries in the microgrid.

use tokio::sync::broadcast;

use std::collections::BTreeSet;
use std::time::Duration;

use crate::{
    Bounds, Error, Formula, LogicalMeterHandle, MicrogridClientHandle,
    client::ElectricalComponentCategory,
    health::HealthyStates,
    metric,
    metric::Metric,
    microgrid::{
        battery_pool_formulas,
        caching_sender::{CachingSender, WeakCachingSender},
        pool_bounds,
        pool_bounds_tracker::PoolBoundsTracker,
        pool_validation::validate_pool_ids,
        telemetry_tracker::battery_pool_telemetry_tracker::{
            BatteryPoolSnapshot, BatteryPoolTelemetryTracker, InverterBatteryGroup,
        },
    },
    quantity::{Energy, Percentage, Power},
};

/// An interface for abstracting over a pool of batteries in the microgrid.
pub struct BatteryPool {
    component_ids: Option<BTreeSet<u64>>,
    client: MicrogridClientHandle,
    logical_meter: LogicalMeterHandle,
    /// The pool's batteries, grouped with the inverters in front of them.
    groups: Vec<InverterBatteryGroup>,
    snapshot_tx: Option<WeakCachingSender<BatteryPoolSnapshot>>,
    bounds_tx: Option<WeakCachingSender<Vec<Bounds<Power>>>>,
}

impl BatteryPool {
    /// Creates a new `BatteryPool` instance with the given component IDs,
    /// client and logical meter handles.
    pub(crate) fn try_new(
        component_ids: Option<BTreeSet<u64>>,
        client: MicrogridClientHandle,
        logical_meter: LogicalMeterHandle,
    ) -> Result<Self, Error> {
        let all_battery_ids = logical_meter
            .graph()
            .components()
            .filter(|c| c.category() == ElectricalComponentCategory::Battery)
            .map(|c| c.id)
            .collect();
        validate_pool_ids(&component_ids, &all_battery_ids, "batteries")
            .inspect_err(|e| tracing::error!("{e}"))?;
        let battery_ids = component_ids.clone().unwrap_or(all_battery_ids);
        // Reject malformed or partial selections (e.g. only one battery of an
        // inverter-battery group) here, and keep the groups so they are derived
        // only once. Errors are logged inside `inverter_battery_groups`.
        let groups = BatteryPoolTelemetryTracker::inverter_battery_groups(
            logical_meter.graph(),
            &battery_ids,
        )?;
        Ok(Self {
            component_ids,
            client,
            logical_meter,
            groups,
            snapshot_tx: None,
            bounds_tx: None,
        })
    }

    /// Returns a formula for the active power of the battery pool.
    pub fn power(&mut self) -> Result<Formula<Power>, Error> {
        self.logical_meter
            .battery::<metric::AcPowerActive>(self.component_ids.clone())
    }

    /// Returns a formula for the pool's usable capacity: the sum over its
    /// batteries of the capacity between each battery's SoC bounds.
    ///
    /// A battery counts while it and at least one inverter in front of it are
    /// healthy, and its capacity and SoC bounds are known.
    ///
    /// A component is healthy while its latest message has no errors, and every
    /// state in it is ready, standby, charging, discharging or relay closed. A
    /// message without a state passes the state check. A component that has
    /// sent nothing yet is not healthy, and health ends once the logical meter
    /// has read no message for `max_age_in_intervals` resampling intervals (see
    /// [`LogicalMeterConfig::with_max_age_in_intervals`]); the message's own
    /// timestamps are not used.
    ///
    /// With the default resampling functions, a value is known while its latest
    /// sample with a value up to the tick is less than `max_age_in_intervals`
    /// resampling intervals older than the tick. The SoC bounds are read from
    /// the first bounds entry of the latest SoC sample up to the tick, under
    /// the same age limit. If there is no entry, or it lacks a limit, the
    /// bounds are not known. A battery whose bounds are equal or inverted
    /// adds 0.
    ///
    /// The formula emits `None` when no battery counts. It also emits `None`
    /// while any value it reads is [not known yet], for example on the first
    /// tick of a component's subscription, even if other batteries count.
    ///
    /// [`LogicalMeterConfig::with_max_age_in_intervals`]: crate::LogicalMeterConfig::with_max_age_in_intervals
    /// [not known yet]: Formula#values-that-are-not-known-yet
    pub fn capacity(&self) -> Formula<Energy> {
        self.logical_meter
            .formula_from_engine(battery_pool_formulas::usable_capacity(&self.groups))
    }

    /// Returns a formula for the pool's state of charge: each battery's SoC,
    /// scaled to its SoC bounds and clamped to 0-100 %, weighted by the
    /// battery's usable capacity (see [`Self::capacity`]).
    ///
    /// A battery counts under the same rules as for [`Self::capacity`], and
    /// while its SoC is known too. A battery whose bounds are equal or inverted
    /// has no weight.
    ///
    /// The formula emits `None` when no battery counts, when the usable
    /// capacity of the batteries that count is zero, and, as for
    /// [`Self::capacity`], while any value it reads is not known yet.
    pub fn soc(&self) -> Formula<Percentage> {
        self.logical_meter
            .formula_from_engine(battery_pool_formulas::soc(&self.groups))
    }

    /// Returns a receiver for the aggregated active-power bounds of the pool,
    /// updated on each snapshot.
    ///
    /// Reuses the running bounds tracker if one exists and still has active
    /// receivers; otherwise starts a new one (which also starts or reuses the
    /// underlying telemetry tracker).
    pub fn power_bounds(&mut self) -> broadcast::Receiver<Vec<Bounds<Power>>> {
        if let Some(tx) = self.bounds_tx.as_ref().and_then(WeakCachingSender::upgrade)
            && tx.receiver_count() > 0
        {
            return tx.subscribe_with_current();
        }
        let snapshot_rx = self.telemetry_snapshots();
        let tx = CachingSender::<Vec<Bounds<Power>>>::new();
        // Subscribe before spawning so the tracker sees a receiver and doesn't
        // stop before this consumer has read anything.
        let rx = tx.subscribe_with_current();
        let tracker = PoolBoundsTracker::new(
            snapshot_rx,
            tx.clone(),
            pool_bounds::compute_battery_pool_bounds::<metric::AcPowerActive, metric::DcPower>,
            format!(
                "{}/{}",
                metric::AcPowerActive::str_name(),
                metric::DcPower::str_name()
            ),
        );
        tokio::spawn(tracker.run());
        self.bounds_tx = Some(tx.downgrade());
        rx
    }

    /// Returns a receiver for a stream of [`BatteryPoolSnapshot`] values,
    /// each reflecting the latest component telemetry partitioned into
    /// healthy and unhealthy sets.
    ///
    /// Reuses the running tracker if one exists and still has active receivers
    /// (including any held by a bounds tracker); otherwise starts a new one.
    pub fn telemetry_snapshots(&mut self) -> broadcast::Receiver<BatteryPoolSnapshot> {
        if let Some(tx) = self
            .snapshot_tx
            .as_ref()
            .and_then(WeakCachingSender::upgrade)
            && tx.receiver_count() > 0
        {
            return tx.subscribe_with_current();
        }
        let tx = CachingSender::<BatteryPoolSnapshot>::new();
        // Subscribe before spawning so the tracker sees a receiver and doesn't
        // stop before this consumer has read anything.
        let rx = tx.subscribe_with_current();
        let tracker = BatteryPoolTelemetryTracker::new(
            self.groups.clone(),
            Duration::from_secs(10),
            HealthyStates::BatteryPool.codes().clone(),
            self.client.clone(),
            tx.clone(),
        );
        tokio::spawn(tracker.run());
        self.snapshot_tx = Some(tx.downgrade());
        rx
    }
}

#[cfg(test)]
mod tests {
    use super::BatteryPool;
    use crate::client::proto::common::microgrid::electrical_components::ElectricalComponentStateCode;
    use crate::client::test_utils::MockComponent;
    use crate::microgrid::test_utils::{fetch_samples, handles, last_snapshot};
    use crate::{Formula, Sample, quantity::Quantity};

    /// grid → meter, with no batteries anywhere.
    fn battery_less_graph() -> MockComponent {
        MockComponent::grid(1).with_children(vec![MockComponent::meter(2)])
    }

    #[tokio::test]
    async fn try_new_none_constructs_an_empty_pool_without_batteries() {
        let (client, lm) = handles(battery_less_graph()).await;
        // A battery-less microgrid is a valid (empty) pool, not an error.
        let mut pool = BatteryPool::try_new(None, client, lm)
            .expect("a battery-less microgrid should yield an empty pool");
        pool.power().expect("empty pool power formula");
    }

    #[tokio::test(start_paused = true)]
    async fn empty_pool_emits_empty_snapshot_and_bounds() {
        let (client, lm) = handles(battery_less_graph()).await;
        let mut pool = BatteryPool::try_new(None, client, lm).unwrap();

        let mut snapshots = pool.telemetry_snapshots();
        let mut bounds = pool.power_bounds();

        let snapshot = last_snapshot(&mut snapshots, 5).await;
        assert!(
            snapshot.groups().is_empty(),
            "empty pool snapshot should have no groups, got {snapshot:?}"
        );

        let bounds = last_snapshot(&mut bounds, 5).await;
        assert!(
            bounds.is_empty(),
            "empty pool should have empty power bounds"
        );
    }

    /// grid → meter → battery_inverter(3) → [battery(4), battery(5)]
    fn shared_inverter_graph() -> MockComponent {
        MockComponent::grid(1).with_children(vec![MockComponent::meter(2).with_children(vec![
                MockComponent::battery_inverter(3).with_children(vec![
                    MockComponent::battery(4),
                    MockComponent::battery(5),
                ]),
            ])])
    }

    #[tokio::test]
    async fn try_new_rejects_partial_inverter_battery_group() {
        // Battery 4 shares inverter 3 with battery 5, so selecting only 4 is a
        // malformed selection. It must be rejected at construction rather than
        // silently surfacing later as an empty snapshot/bounds value.
        let (client, lm) = handles(shared_inverter_graph()).await;
        assert!(
            BatteryPool::try_new(Some([4].into()), client, lm).is_err(),
            "a partial inverter-battery group must be rejected"
        );
    }

    /// grid → meter → battery_inverter(3) → [battery(4), battery(5)], with 20
    /// frames of telemetry: battery 4 at 1000 Wh, bounds 10-90 %, SoC 50 %;
    /// battery 5 at 2000 Wh, bounds 50-100 %, SoC 100 %. Battery 5 reports
    /// `battery_5_state`.
    fn soc_graph(battery_5_state: ElectricalComponentStateCode) -> MockComponent {
        MockComponent::grid(1).with_children(vec![MockComponent::meter(2).with_children(vec![
            MockComponent::battery_inverter(3)
                .with_power(vec![0.0; 20])
                .with_children(vec![
                    MockComponent::battery(4)
                        .with_capacity(vec![1000.0; 20])
                        .with_soc(vec![50.0; 20])
                        .add_sample_soc_bounds(Some(10.0), Some(90.0)),
                    MockComponent::battery(5)
                        .with_capacity(vec![2000.0; 20])
                        .with_soc(vec![100.0; 20])
                        .add_sample_soc_bounds(Some(50.0), Some(100.0))
                        .with_state(battery_5_state),
                ]),
        ])])
    }

    /// The last of the first `count` samples of `formula`. The first samples of
    /// a subscription can be `None` while its components are being subscribed.
    async fn last_sample<Q: Quantity + 'static>(formula: Formula<Q>, count: usize) -> Sample<Q> {
        fetch_samples(formula, count).await.pop().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_sums_the_usable_capacity_of_healthy_batteries() {
        let (client, lm) = handles(soc_graph(ElectricalComponentStateCode::Ready)).await;
        let pool = BatteryPool::try_new(None, client, lm).unwrap();
        let sample = last_sample(pool.capacity(), 4).await;
        assert_eq!(
            sample.value().map(|capacity| capacity.as_watthours()),
            Some(800.0 + 1000.0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn soc_is_weighted_by_usable_capacity() {
        let (client, lm) = handles(soc_graph(ElectricalComponentStateCode::Ready)).await;
        let pool = BatteryPool::try_new(None, client, lm).unwrap();
        let sample = last_sample(pool.soc(), 4).await;
        let soc = sample.value().unwrap().as_percentage();
        // (800 Wh * 50 % + 1000 Wh * 100 %) / 1800 Wh
        assert!((soc - 1400.0 / 18.0).abs() < 1e-3, "{soc}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_unhealthy_battery_does_not_count() {
        let (client, lm) = handles(soc_graph(ElectricalComponentStateCode::Error)).await;
        let pool = BatteryPool::try_new(None, client, lm).unwrap();
        let soc = last_sample(pool.soc(), 4).await;
        assert_eq!(soc.value().map(|soc| soc.as_percentage()), Some(50.0));
        let capacity = last_sample(pool.capacity(), 4).await;
        assert_eq!(
            capacity.value().map(|capacity| capacity.as_watthours()),
            Some(800.0)
        );
    }
}
