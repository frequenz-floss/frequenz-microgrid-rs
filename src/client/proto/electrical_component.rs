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

    /// Returns the rated fuse current of a grid connection point.
    ///
    /// This is the highest current a fuse at the grid connection point can
    /// carry safely. It applies to each of the three phases on its own, in
    /// both directions, so a phase current `i` has to stay within
    /// `-rated_fuse_current <= i <= rated_fuse_current`.
    ///
    /// Returns `None` for a component of another category, and for a grid
    /// connection point that does not report a rating.
    pub fn rated_fuse_current(&self) -> Option<Current> {
        let Some(info) = &self.category_specific_info else {
            return None;
        };
        let Some(Kind::GridConnectionPoint(grid)) = &info.kind else {
            return None;
        };
        // The field has no presence in the API, so an unset rating arrives
        // as 0, which is not a current a fuse could carry.
        (grid.rated_fuse_current > 0).then(|| Current::from_amperes(grid.rated_fuse_current as f32))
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
    use super::*;
    use crate::client::proto::common::microgrid::electrical_components::{
        ElectricalComponentCategorySpecificInfo, GridConnectionPoint,
    };

    fn grid(rated_fuse_current: u32) -> ElectricalComponent {
        ElectricalComponent {
            id: 1,
            category: ElectricalComponentCategory::GridConnectionPoint as i32,
            category_specific_info: Some(ElectricalComponentCategorySpecificInfo {
                kind: Some(Kind::GridConnectionPoint(GridConnectionPoint {
                    rated_fuse_current,
                })),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn rated_fuse_current_reads_the_rating_of_a_grid_connection_point() {
        assert_eq!(
            grid(500).rated_fuse_current().map(|c| c.as_amperes()),
            Some(500.0),
        );
    }

    #[test]
    fn rated_fuse_current_is_none_without_a_rating() {
        // The field has no presence, so an unset rating arrives as 0.
        assert_eq!(grid(0).rated_fuse_current(), None);

        let no_info = ElectricalComponent {
            id: 1,
            category: ElectricalComponentCategory::GridConnectionPoint as i32,
            ..Default::default()
        };
        assert_eq!(no_info.rated_fuse_current(), None);
    }

    #[test]
    fn rated_fuse_current_is_none_for_another_category() {
        let inverter = ElectricalComponent {
            id: 1,
            category: ElectricalComponentCategory::Inverter as i32,
            category_specific_info: Some(ElectricalComponentCategorySpecificInfo {
                kind: Some(Kind::Inverter(
                    crate::client::proto::common::microgrid::electrical_components::Inverter {
                        r#type: InverterType::Battery as i32,
                    },
                )),
            }),
            ..Default::default()
        };
        assert_eq!(inverter.rated_fuse_current(), None);
    }
}
