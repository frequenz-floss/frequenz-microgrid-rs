# Frequenz Microgrid Release Notes

## Summary

The logical meter now evaluates formulas once per resampling tick, against one snapshot of component data. Composed formulas no longer subscribe to each operand separately, and the logical meter subscribes to a component only when a formula reads it.

This release also adds setting the active and reactive power of components, formulas for a battery pool's usable capacity and state of charge, a `Grid` with power, reactive power and power factor formulas, and connection settings for the microgrid client. It fixes several problems with telemetry streams that fail, or that nothing reads any more.

This release has breaking changes, most of them in the formula API: see Upgrading.

## Upgrading

- `Formula<Q>` is now a struct with one type parameter instead of the `Formula<QOut, QIn1, QIn2>` enum.
  - The `FormulaSubscriber` trait is gone: `subscribe()` is a method on `Formula`, so remove `use frequenz_microgrid::FormulaSubscriber`. Use `Formula<Q>` where you used `FormulaSubscriber` bounds or trait objects. A type that implemented `FormulaSubscriber` can no longer be used in a formula: subscribe to it on its own and combine the streams yourself.
  - The enum variants are gone, `Formula::Subscriber`, `Formula::Multiply` and `Formula::Divide` included. Build formulas with the operators and methods instead: a formula can be multiplied or divided by an `f32`, or multiplied by a `Percentage`.
  - `coalesce`, `min`, `max` and `avg` no longer return `Result`: drop the `?`.
- `FormulaOperand<Q>`, the operand of `+`, `-`, `coalesce`, `min`, `max` and `avg`, is now public. It holds a formula or a constant of the same quantity.
  - An external `broadcast::Receiver` can no longer be used as an operand. Subscribe to the formula and combine the streams yourself.
  - `avg` takes `Vec<impl Into<FormulaOperand<Q>>>`, so an empty list needs its type spelled out, e.g. `Vec::<Formula<Power>>::new()`.
- A formula that combines formulas from different logical meters can still be built, but its `subscribe()` now fails with `ErrorKind::FormulaEngineError`. Each `Microgrid::try_new` and each `LogicalMeterHandle::try_new` call creates its own logical meter. Clones of a handle share it, and so does a `Microgrid` built from that handle with `new_from_handles`. Subscribe to each formula on its own and combine the streams yourself.
- `Metric::FormulaType` is removed. No public API returned it; use the `Formula<M::QuantityType>` that the `LogicalMeterHandle` methods return.
- `Formula`'s `Display` output changed.
  - The `METRIC_X::(...)` wrapper around each formula from the component graph is gone, and every component carries its metric instead, e.g. `#2:AC_POWER_ACTIVE`.
  - Parentheses appear only where precedence or left associativity needs them.
  - Constants render as plain numbers in the quantity's base unit: `5 W` is now `5`, `Power::from_kilowatts(100.0)` is `100000`, and `0.0` is `0`.
- `ErrorKind::DroppedUnusedFormulas` is removed. No public API returned it, so remove any match arm or comparison on it.
- A NaN or infinite component value, constant or intermediate result is now treated as missing data. `COALESCE` moves past it to its next operand, `AVG` skips it, and the other operators give `None`.
- The formulas from `LogicalMeterHandle::consumer` and `LogicalMeterHandle::producer` are no longer clamped at zero, because component graph 0.6.3 removed the clamps: they replaced valid values of metrics other than active power, such as reactive power, with zero.
  - The consumer formula can now be negative. For active power, combine it with `max` and a zero `Power` to get the old result. With phantom loads included, the consumer formula is unchanged.
  - A producer that draws power now adds a positive value instead of zero, so the producer total can be positive. For example, with PV and a CHP behind separate meters, PV producing 10 kW and the CHP drawing 2 kW used to give -10 kW and now give -8 kW.
  - Combining the producer formula with `min` and a zero `Power` gets close to the old result, but differs from it when one producer draws power while another produces.
- The first samples of a new subscription may be `None`. `subscribe()` returns as soon as the request is queued, and the component subscriptions complete later.
  - A formula emits `None` while a component it reads is still being subscribed, and on the first tick after that if the component has not sent anything for that tick yet.
  - So a `None` in the first samples does not always mean the data is missing.
- A `COALESCE` fallback is subscribed only once the primary's value is missing, for example because the primary stopped sending data, does not send the metric, or sends NaN.
  - While its fallback is being subscribed, a `COALESCE` can emit `None` for a few ticks. The fallback is used once it sends data. If it sends nothing by the second tick after its subscription completes, the `COALESCE` moves on to its next operand.
  - When the primary has a value again, the fallback stays subscribed until no formula has read it for three ticks in a row, by default.
- If the microgrid client stops running, components that are not subscribed yet can no longer be subscribed. A formula sends `None` on every tick on which it reads such a component, and its stream stays open.
- `Quantity` can no longer be implemented outside this crate. Use the quantity types this crate provides.
- `MicrogridClientHandle::list_electrical_components` and `list_electrical_component_connections` now return an `ErrorKind::APIServerError` when the call to the service fails, like `augment_electrical_component_bounds` and `set_electrical_component_power`. Before, they returned an `ErrorKind::ConnectionFailure`. If you match on the error kind of these calls, match on `ErrorKind::APIServerError` instead.
- `MicrogridClientHandle::try_new`, and so `Microgrid::try_new`, now use the default `MicrogridClientConfig`:
  - A list, bounds or set-power call fails if the TCP connection to the service can't be made within 5 seconds, not counting the DNS lookup.
  - A list or bounds request fails with an `ErrorKind::APIServerError` if the service doesn't answer it within 10 seconds of the client starting it. `Microgrid::try_new` and `LogicalMeterHandle::try_new` retry a failed list, so with a service that always takes longer, they never return.
  - The client closes a connection when the service stops answering its pings.
  - If connecting or answering can take longer, or if your service, or a proxy in front of it, rejects keepalive pings, create the client with `MicrogridClientHandle::try_new_with_config` and a `MicrogridClientConfig` built with `with_connect_timeout`, `with_request_timeout` or `without_keep_alive`, for example `MicrogridClientConfig::default().without_keep_alive()`. For a `Microgrid`, pass that client and a `LogicalMeterHandle` created on it to `Microgrid::new_from_handles`.
- A handle from `MicrogridClientHandle::new_from_client` now fails a list or bounds request with an `ErrorKind::APIServerError` if the service doesn't answer it within 10 seconds of the client starting it. This timeout can't be changed for such a handle.

## New Features

- `Cargo.toml` now declares the minimum supported Rust version, 1.90. Version 0.7.1 already needed Rust 1.90.
- All operands of a composed formula, including operands of different metrics, are evaluated against the same tick's snapshot instead of being lined up by timestamp.
- The logical meter subscribes to component telemetry on demand: to a component only when a formula reads it, and to a `COALESCE` fallback only once the primary's value is missing. By default, a component whose subscription has succeeded is unsubscribed on the third tick in a row in which no formula reads it. The first tick after the wall clock jumps by more than one resampling interval is left out: it is not counted as unread, and a read on that tick does not reset the count. Change this with `LogicalMeterConfig::with_unsubscribe_after_unread_ticks`.
- `MicrogridClientHandle::set_electrical_component_power` sets the active or reactive power of an electrical component: a `Power` sets active power, a `ReactivePower` sets reactive power. It returns once the API service accepts the request, with the time until which the setpoint stays in effect and a receiver for the outcome (`SetPowerOutcome::Success`, `Failed` or `Overridden`).
  - Before the service accepts the request, a rejection, a gRPC error or a broken response stream, for example after a lost connection, returns an `ErrorKind::APIServerError`. After that, such an error resolves the outcome receiver. An error from a broken connection doesn't mean that the setpoint wasn't applied.
  - Each call runs in its own task, so the client goes on handling other requests while it waits. Until its outcome arrives, a call keeps an HTTP/2 stream open on the client's connection. The service limits how many can be open, and at that limit the client stops handling requests until a stream closes, so drop outcome receivers that you don't need. Two calls for the same component can reach the service in either order, unless the first has been accepted before the second starts.
- `Formula<Q> * Percentage` scales a formula by a percentage.
- `Formula<Q>` implements `Clone`, and `avg` accepts constants as well as formulas.
- `BatteryPool::capacity` and `BatteryPool::soc` return formulas for the pool's usable capacity and its state of charge (SoC).
  - The usable capacity of a battery is its capacity between its SoC bounds; for example, a 1000 Wh battery with SoC bounds of 10 % and 90 % has 800 Wh. The pool's SoC is each battery's SoC scaled to its SoC bounds and clamped to 0-100 %, weighted by the battery's usable capacity.
  - A battery counts only while it and at least one inverter in front of it are healthy. A component is healthy while its latest message has no errors, and every state in it is ready, standby, charging, discharging or relay closed. A message without a state passes the state check. A component that has sent nothing yet is not healthy, and health ends once no message has come for `max_age_in_intervals` resampling intervals, whatever the message's timestamps.
  - A battery also needs its capacity and SoC bounds, and for the SoC, its SoC. With the default resampling functions, a value counts while its latest sample with a value up to the tick is less than `max_age_in_intervals` resampling intervals old. The SoC bounds are the first bounds entry of the latest SoC sample up to the tick, under the same age limit, and it must carry both limits.
  - The SoC bounds and the health of each component resample with the last value seen, whatever resampling function is configured.
  - Each formula reads `None` while no battery counts. The SoC also reads `None` while the batteries that count have no usable capacity.
- `Microgrid::grid` returns a `Grid`, with formulas for the active power and the reactive power at the grid connection point.
- `Grid::power_factor::<C>()` returns a formula for the power factor at the grid connection point, in the new `PowerFactor<C>` quantity. `C` is a sign convention from the new `quantity::power_factor` module, `ActivePowerDirection` or `LeadLag`, and power factors of different conventions don't mix.
  - Its magnitude is `|P| / SQRT(P² + Q²)`, from the grid's active power `P` and reactive power `Q`. With several meters at the grid connection point, it is the power factor of their summed flow. A meter's own power-factor metric is not read.
  - With `ActivePowerDirection`, the convention of IEC meters, the power factor has the sign of the active power: positive while the microgrid draws power from the grid, negative while it feeds power in. The sign of `Grid::reactive_power` tells whether the current flowing into the microgrid leads (negative) or lags (positive) the voltage.
  - With `LeadLag`, it is positive while the active and reactive power have the same sign, which four-quadrant meters call lagging, negative while their signs differ, and 1 at zero reactive power with nonzero active power. Some meters sign the power factor this way in their IEEE mode; others sign it by the reactive power alone.
  - For example, 30 kW drawn with 40 kVAR inductive gives 0.6 in both conventions. 30 kW fed in with 40 kVAR capacitive gives -0.6 with `ActivePowerDirection` and 0.6 with `LeadLag`.
  - The method's documentation says how resampling, missing values and the grid formula's fallbacks affect the result.
- `test-utils`: `MockComponent::with_soc(soc)` sends a SoC sample per frame, `add_sample_soc_bounds(lower, upper)` attaches bounds to every SoC sample, and `with_capacity(capacity)` sends a battery capacity sample per frame.
- `test-utils`: `MockMicrogridApiClient::open_telemetry_streams()` reports which components have an open telemetry stream, and `wait_for_open_streams()` waits until that set matches an expected one, and panics if it still does not match after the given number of attempts. `MockComponent::with_failed_starts(count)` makes the first `count` attempts to start a component's telemetry stream fail.
- `test-utils`: `MockMicrogridApiClient::with_set_power_statuses()` sets the statuses that each set-power response stream sends, `ACCEPTED` and then `SUCCESS` by default, and `set_power_calls_handle()` returns the set-power requests received. A set-power request with a lifetime outside the 10 to 900 seconds the API allows fails with `INVALID_ARGUMENT`. `MockMicrogridApiClient` now implements `Clone`.
- `MicrogridClientHandle::try_new_with_config` takes a `MicrogridClientConfig` with the connection settings: a connect timeout, a timeout for list and bounds requests and telemetry stream starts, and HTTP/2 keepalive pings that close a connection the service no longer answers on. The defaults are a 5-second connect timeout, a 10-second request timeout, and a ping after 60 seconds without data from the service, also while no call is running, with a 20-second timeout. `try_new_with_config` rejects a zero duration, and a keepalive duration over an hour, with `ErrorKind::InvalidConfig`.

## Bug Fixes

- The microgrid client now stops its background task once every `MicrogridClientHandle` and every telemetry receiver from it is dropped. Until then, it keeps reconnecting telemetry streams that still have receivers. Before, once the last handle was dropped, the task used a full CPU core.
- The microgrid client's telemetry stream retries hold up other requests for less time.
  - A telemetry stream that the service doesn't start within the request timeout, 10 seconds by default, counts as failed and is retried. Before, a stream start that the service never answered held up other requests for good.
  - A round of retries starts no more streams once it has run for a second, and the next round comes a second later, so a waiting request gets a turn in between. Before, while the service couldn't be reached, retrying many failed streams could hold up other requests for one connection attempt per stream.
  - A stream is now due for a retry 3 seconds after its last failed attempt. Before, its retries were due every 3 seconds counted from its first failure, so a stream whose attempts took longer than that was retried as soon as each attempt failed.
- `MicrogridClientHandle::augment_electrical_component_bounds` now sends a negative `request_lifetime` as 0 seconds, which the API doesn't allow, so the service can reject it. Before, a lifetime of -1 second or less was left out of the request, and the service applied its default lifetime.
- The microgrid client now closes a component's telemetry stream as soon as its last receiver is dropped. Before, the stream stayed open until the component sent its next message or the stream failed, so a component that sent nothing more could keep its stream open indefinitely.
- The microgrid client no longer retries a failed telemetry stream after all its receivers are dropped. Before, it retried every few seconds for as long as the API kept failing.
- The microgrid client no longer hangs when many telemetry streams start or fail at the same time, for example after a connection loss while more than 50 telemetry streams are open. Before, it stopped starting and reconnecting streams and stopped answering requests.
- On the first tick after the wall clock jumps by more than one resampling interval, a formula that reads a component now sends `None`, except in rare cases where new data arrives while the tick is being processed. Before, it was computed from resamplers with no data, so `COALESCE(#1, 0)` sent a made-up 0.
- When the logical meter cannot resample one metric of a component on a tick, the formulas that read it send `None` for that tick, and the other formulas are not affected. Before, no formula sent anything on that tick, and this could repeat for up to one more tick per resampled metric.
