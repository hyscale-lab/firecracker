// SPDX-License-Identifier: Apache-2.0

//! What a snapshot holds of a channel endpoint: its configuration and its PCI
//! state. The memory objects and the events are not in it, so a restored
//! endpoint is unbound until the manager binds it to new ones.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::device::registers;
use super::{VortexDevice, VortexError};
use crate::pci::PciSBDF;
use crate::pci::configuration::{Bars, PciConfiguration, PciConfigurationState};
use crate::pci::msix::{MsixConfig, MsixConfigState};
use crate::snapshot::Persist;
use crate::vmm_config::vortex::{VortexConfig, VortexConfigError};
use crate::vstate::vm::KvmVm;

/// The state of one endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VortexState {
    config: VortexConfig,
    sbdf: PciSBDF,
    configuration: PciConfigurationState,
    bars: Bars,
    msix: MsixConfigState,
    msix_cap: u16,
    // Where the regions are. `bars` may hold other addresses, which the
    // guest wrote and the device did not follow.
    regs_addr: u64,
    ctrl_addr: u64,
    shared_addr: u64,
}

impl Persist<'_> for VortexDevice {
    type State = VortexState;
    type ConstructorArgs = Arc<KvmVm>;
    type Error = VortexConfigError;

    fn save(&self) -> VortexState {
        VortexState {
            config: self.config.clone(),
            sbdf: self.msix.sbdf,
            configuration: self.configuration.state(),
            bars: self.bars,
            msix: self.msix.state(),
            msix_cap: self.msix_cap,
            regs_addr: self.regs_addr,
            ctrl_addr: self.ctrl_addr,
            shared_addr: self.shared_addr,
        }
    }

    /// Restores an unbound endpoint. Its guest addresses are still allocated:
    /// the allocator is part of the snapshot. As for a virtio device, the
    /// caller sets the GSI routes and then enables the unmasked vectors.
    fn restore(vm: Arc<KvmVm>, state: &VortexState) -> Result<Self, VortexConfigError> {
        // Check on snapshot data: what a declared endpoint is checked for.
        state.config.check()?;
        let msix = MsixConfig::from_state(state.msix.clone(), vm.clone(), state.sbdf)
            .map_err(VortexError::Interrupt)?;
        // Check on snapshot data: a binding uses the one vector.
        if msix.vectors.vectors.len() != 1 {
            return Err(VortexError::Vectors(msix.vectors.vectors.len()).into());
        }
        Ok(Self {
            configuration: PciConfiguration::type0_from_state(state.configuration.clone())
                .map_err(VortexError::Configuration)?,
            bars: state.bars,
            msix,
            msix_cap: state.msix_cap,
            regs: registers(&state.config),
            regs_addr: state.regs_addr,
            ctrl_addr: state.ctrl_addr,
            shared_addr: state.shared_addr,
            // Slot numbers are not in the snapshot: the restored VM numbers
            // its slots anew.
            slot: vm.next_kvm_slot(3).ok_or(VortexError::NoSlot)?,
            bound: None,
            config: state.config.clone(),
            vm,
        })
    }
}
