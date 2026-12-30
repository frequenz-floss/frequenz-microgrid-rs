// License: MIT
// Copyright © 2026 Frequenz Energy-as-a-Service GmbH

//! Extensions to the generated protobuf code for electrical components.

use crate::client::{
    ElectricalComponent, ElectricalComponentCategory,
    proto::common::microgrid::electrical_components::{
        InverterType, electrical_component_category_specific_info::Kind,
    },
};
use crate::quantity::Current;

impl ElectricalComponent {
    /// Returns true if the component is an inverter, false otherwise.
    pub fn is_inverter(&self) -> bool {
        matches!(
            ElectricalComponentCategory::try_from(self.category),
            Ok(ElectricalComponentCategory::Inverter)
        )
    }

    /// Returns true if the component is a PV inverter, false otherwise.
    pub fn is_pv_inverter(&self) -> bool {
        if let Some(info) = &self.category_specific_info
            && let Some(Kind::Inverter(inverter_info)) = &info.kind
        {
            return matches!(
                InverterType::try_from(inverter_info.r#type),
                Ok(InverterType::Pv)
            );
        }
        false
    }

    /// Returns true if the component is a battery inverter, false otherwise.
    pub fn is_battery_inverter(&self) -> bool {
        if let Some(info) = &self.category_specific_info
            && let Some(Kind::Inverter(inverter_info)) = &info.kind
        {
            return matches!(
                InverterType::try_from(inverter_info.r#type),
                Ok(InverterType::Battery)
            );
        }
        false
    }

    /// Returns `None` if the component has no grid connection point info.
    /// This is the case for a component of another category, and for a grid
    /// connection point for which the API sends no info.
    ///
    /// Otherwise returns the API's `rated_fuse_current` field as reported,
    /// 0 A included: the API does not distinguish a rating of 0 from no
    /// rating set. [`Grid::rated_fuse_current`](crate::Grid::rated_fuse_current)
    /// is the public way to read this.
    pub(crate) fn rated_fuse_current(&self) -> Option<Current> {
        let Some(info) = &self.category_specific_info else {
            return None;
        };
        let Some(Kind::GridConnectionPoint(grid)) = &info.kind else {
            return None;
        };
        Some(Current::from_amperes(grid.rated_fuse_current as f32))
    }

    /// Returns true if the component is a hybrid inverter, false otherwise.
    pub fn is_hybrid_inverter(&self) -> bool {
        if let Some(info) = &self.category_specific_info
            && let Some(Kind::Inverter(inverter_info)) = &info.kind
        {
            return matches!(
                InverterType::try_from(inverter_info.r#type),
                Ok(InverterType::Hybrid)
            );
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use crate::{client::test_utils::MockComponent, quantity::Current};

    #[test]
    fn rated_fuse_current_reads_the_rating_of_a_grid_connection_point() {
        for amperes in [0, 500] {
            let grid = MockComponent::grid(1)
                .with_rated_fuse_current(amperes)
                .component;
            assert_eq!(
                grid.rated_fuse_current(),
                Some(Current::from_amperes(amperes as f32)),
            );
        }
    }

    #[test]
    fn rated_fuse_current_is_none_without_grid_connection_point_info() {
        let no_info = MockComponent::grid(1).component;
        assert_eq!(no_info.rated_fuse_current(), None);

        let inverter = MockComponent::battery_inverter(1).component;
        assert_eq!(inverter.rated_fuse_current(), None);
    }
}
