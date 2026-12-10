# Frequenz Microgrid Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

## New Features

- `Grid::rated_fuse_current()` returns the rated fuse current of the grid connection point: the highest current that the fuse is designed to carry safely under normal operating conditions. It applies to each of the three phases on its own, for current flowing in or out. The method returns 0 A when the API reports a rating of 0, or no rating, because the API does not distinguish the two. `test-utils`: `MockComponent::with_rated_fuse_current()` sets the rating of a mock grid connection point.
- `test-utils`: `MockComponent::with_per_phase_current()` and `with_phase_to_neutral_voltage()` add per-phase samples to the telemetry frames, so a test can drive the three `AcCurrentPhase*` and `AcVoltagePhase*N` metrics. Each takes one triple per frame, in amperes and volts, starting with the first frame.

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->
