// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! Shared test helpers for the microgrid and logical-meter tests.

use std::collections::{BTreeSet, HashMap};

use chrono::TimeDelta;
use frequenz_microgrid_formula_engine::Reading;

use crate::client::proto::common::metrics::{Bounds as PbBounds, Metric as MetricPb, MetricSample};
use crate::client::proto::common::microgrid::electrical_components::ElectricalComponentTelemetry;
use crate::client::test_utils::{MockComponent, MockMicrogridApiClient};
use crate::logical_meter::formula::{EngineFormula, Field, Key};
use crate::quantity::Quantity;
use crate::{
    Formula, InverterBatteryGroup, LogicalMeterConfig, LogicalMeterHandle, MicrogridClientHandle,
    Sample,
};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};

/// Builds an [`ElectricalComponentTelemetry`] for `id` carrying a single
/// active-power sample whose `bounds` are the given `(lower, upper)` pairs.
pub(crate) fn telem_with_power_bounds(
    id: u64,
    bounds: Vec<(Option<f32>, Option<f32>)>,
) -> ElectricalComponentTelemetry {
    ElectricalComponentTelemetry {
        electrical_component_id: id,
        metric_samples: vec![MetricSample {
            sample_time: None,
            metric: MetricPb::AcPowerActive as i32,
            value: None,
            bounds: bounds
                .into_iter()
                .map(|(lower, upper)| PbBounds { lower, upper })
                .collect(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Builds client and logical-meter handles backed by the given mock graph.
///
/// The logical meter reads the mock's clock, so under paused time its
/// resampling ticks and the mock's telemetry timestamps share one timeline.
pub(crate) async fn handles(graph: MockComponent) -> (MicrogridClientHandle, LogicalMeterHandle) {
    let api = MockMicrogridApiClient::new(graph);
    let clock = api.clock();
    let client = MicrogridClientHandle::new_from_client(api);
    let lm = LogicalMeterHandle::try_new_with_clock(
        client.clone(),
        LogicalMeterConfig::new(TimeDelta::try_seconds(1).unwrap()),
        clock,
    )
    .await
    .unwrap();
    (client, lm)
}

/// Advances `steps` * 100ms of simulated time to let the producer task run,
/// then returns the most recent value the broadcast channel has delivered.
pub(crate) async fn last_snapshot<T: Clone>(
    rx: &mut tokio::sync::broadcast::Receiver<T>,
    steps: u32,
) -> T {
    use tokio::sync::broadcast::error::TryRecvError;
    for _ in 0..steps {
        tokio::time::advance(std::time::Duration::from_millis(100)).await;
    }
    let mut latest = None;
    loop {
        match rx.try_recv() {
            Ok(value) => latest = Some(value),
            Err(TryRecvError::Lagged(_)) => continue,
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }
    latest.expect("a value should have been published")
}

/// An inverter-battery group of the given inverters and batteries.
pub(crate) fn group(inverter_ids: &[u64], battery_ids: &[u64]) -> InverterBatteryGroup {
    InverterBatteryGroup::new(
        inverter_ids.iter().copied().collect::<BTreeSet<_>>(),
        battery_ids.iter().copied().collect::<BTreeSet<_>>(),
    )
}

/// The first `count` samples of `formula`, from a new subscription.
pub(crate) async fn fetch_samples<Q: Quantity + 'static>(
    formula: Formula<Q>,
    count: usize,
) -> Vec<Sample<Q>> {
    let rx = formula.subscribe().await.unwrap();
    BroadcastStream::new(rx)
        .take(count)
        .map(|sample| sample.unwrap())
        .collect()
        .await
}

/// The last of the first `count` samples of `formula`. The first samples of a
/// subscription can be `None` while its components are being subscribed.
pub(crate) async fn last_sample<Q: Quantity + 'static>(
    formula: Formula<Q>,
    count: usize,
) -> Sample<Q> {
    fetch_samples(formula, count).await.pop().unwrap()
}

/// The key of a leaf reading `field` of the given component.
pub(crate) fn key(component_id: u64, field: Field) -> Key {
    Key {
        component_id,
        field,
    }
}

/// Evaluates `expr` against `readings`; later readings of a key replace earlier
/// ones.
pub(crate) fn evaluate(
    expr: &EngineFormula,
    readings: impl IntoIterator<Item = (Key, Option<f32>)>,
) -> Option<f32> {
    let mut values: HashMap<Key, Option<f32>> = readings.into_iter().collect();
    match expr.evaluate(&mut values).unwrap() {
        Reading::Known(value) => value,
        Reading::Unknown => panic!("every leaf must have a reading"),
    }
}
