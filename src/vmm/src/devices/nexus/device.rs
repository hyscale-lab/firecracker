// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Barrier};

use kvm_bindings::{KVM_MEM_READONLY, kvm_userspace_memory_region};
use kvm_ioctls::{IoEventAddress, NoDatamatch};
use vm_allocator::AllocPolicy;
use vmm_sys_util::eventfd::EventFd;

use super::objects::{Mapping, Objects};
use super::{
    CTRL_BAR, DEVICE_ID, MSIX_PBA_OFFSET, MSIX_TABLE_OFFSET, NexusError, REG_CTRL_SIZE,
    REG_DOORBELL, REG_ID, REG_SHARED_SIZE, REGS_BAR, REGS_BAR_SIZE, REGS_LEN, SHARED_BAR,
    VENDOR_ID,
};
use crate::logger::{error, info};
use crate::pci::configuration::{
    BAR0_REG_IDX, BarPrefetchable, Bars, NUM_BAR_REGS, PciConfiguration,
};
use crate::pci::msix::{MsixCap, MsixConfig};
use crate::pci::{PciClassCode, PciDevice, PciSBDF};
use crate::utils::u64_to_usize;
use crate::vmm_config::nexus::NexusConfig;
use crate::vstate::bus::BusDevice;
use crate::vstate::interrupts::InterruptError;
use crate::vstate::vm::KvmVm;

/// What a bound endpoint holds in this process.
#[derive(Debug)]
pub(super) struct Bound {
    /// The host side of the memory slots: own control region, peer control
    /// region, shared region.
    maps: [Mapping; 3],
    /// How many of `maps`, from the first, have their memory slot installed.
    slots: u32,
    /// The ioeventfd of the doorbell register.
    doorbell: EventFd,
}

/// One channel endpoint. `persist.rs` saves and restores the fields.
#[derive(Debug)]
pub struct NexusDevice {
    pub(super) config: NexusConfig,
    pub(super) vm: Arc<KvmVm>,
    pub(super) configuration: PciConfiguration,
    pub(super) bars: Bars,
    pub(super) msix: MsixConfig,
    /// Byte offset of the MSI-X capability in the configuration space.
    pub(super) msix_cap: u16,
    /// The registers. The guest cannot change any of them.
    pub(super) regs: [u8; REGS_LEN],
    /// Guest address of each BAR. Invariant: they never change after `new`
    /// (see `write_config_register`), so a binding made at any time uses them.
    pub(super) regs_addr: u64,
    pub(super) ctrl_addr: u64,
    pub(super) shared_addr: u64,
    /// The first of three KVM slot numbers, used again by every binding.
    pub(super) slot: u32,
    pub(super) bound: Option<Bound>,
}

impl NexusDevice {
    /// Creates an unbound endpoint. `config` was checked by
    /// `NexusBuilder::insert`.
    pub fn new(vm: &Arc<KvmVm>, config: NexusConfig, sbdf: PciSBDF) -> Result<Self, NexusError> {
        // A BAR is a power of two in size and aligned to its size. A data
        // area on 2 MiB pages is at least 2 MiB, so its BAR is 2 MiB aligned
        // and KVM can map it with huge pages.
        let mut bars = Bars::default();
        let mut allocate = |bar, size, prefetchable| {
            // Linux relocates non-prefetchable BARs out of the prefetchable high window.
            // Our MMIO handler and doorbell stay at the address assigned here.
            let mut resources = vm.resource_allocator();
            let window = match prefetchable {
                BarPrefetchable::No => &mut resources.mmio32_memory,
                BarPrefetchable::Yes => &mut resources.mmio64_memory,
            };
            let range = window
                .allocate(size, size, AllocPolicy::FirstMatch)
                .map_err(NexusError::Allocate)?;
            bars.set_bar_64(bar, range.start(), size, prefetchable);
            Ok(range.start())
        };
        let regs_addr = allocate(REGS_BAR, REGS_BAR_SIZE, BarPrefetchable::No)?;
        let ctrl_addr = allocate(
            CTRL_BAR,
            (2 * config.ctrl_size).next_power_of_two(),
            BarPrefetchable::Yes,
        )?;
        let shared_addr = allocate(
            SHARED_BAR,
            config.shared_size.next_power_of_two(),
            BarPrefetchable::Yes,
        )?;

        let vectors = KvmVm::create_msix_group(vm.clone(), 1).map_err(NexusError::Interrupt)?;
        let mut configuration = PciConfiguration::new_type0(
            VENDOR_ID,
            DEVICE_ID,
            0,
            PciClassCode::MemoryController,
            0x80, // other memory controller
            VENDOR_ID,
            DEVICE_ID,
        );
        let msix_cap = configuration.add_capability(&MsixCap::new(
            REGS_BAR,
            1,
            MSIX_TABLE_OFFSET,
            REGS_BAR,
            MSIX_PBA_OFFSET,
        ));

        Ok(Self {
            vm: vm.clone(),
            configuration,
            bars,
            msix: MsixConfig::new(Arc::new(vectors), sbdf),
            msix_cap: msix_cap.into(),
            regs: registers(&config),
            regs_addr,
            ctrl_addr,
            shared_addr,
            slot: vm.next_kvm_slot(3).ok_or(NexusError::NoSlot)?,
            bound: None,
            config,
        })
    }

    /// The endpoint's configuration.
    pub fn config(&self) -> &NexusConfig {
        &self.config
    }

    /// Guest address of BAR 0, the only BAR this process emulates.
    pub fn regs_addr(&self) -> u64 {
        self.regs_addr
    }

    /// The endpoint's place on the PCI bus.
    pub fn sbdf(&self) -> PciSBDF {
        self.msix.sbdf
    }

    /// Registers the irqfd of the vector if the restored MSI-X state has it
    /// unmasked. Must run after the VM's GSI routes are set.
    pub fn enable_unmasked_vectors(&self) -> Result<(), NexusError> {
        self.msix
            .enable_unmasked_vectors()
            .map_err(NexusError::Interrupt)
    }

    /// Binds the endpoint to `objects`, in place of what it was bound to.
    /// After an error the endpoint is unbound. Must run on the VMM thread:
    /// the vCPU threads may not change memory slots.
    pub fn bind(&mut self, objects: Objects) -> Result<(), NexusError> {
        self.unbind();
        let map = |name, file, len, writable| {
            Mapping::new(file, len, writable).map_err(|err| NexusError::Map(name, err))
        };
        let ctrl = self.config.ctrl_size;
        let maps = [
            map("own control region", &objects.own, ctrl, true)?,
            // Read-only here too: nothing in this process writes it either.
            map("peer control region", &objects.peer, ctrl, false)?,
            map(
                "shared region",
                &objects.shared,
                self.config.shared_size,
                true,
            )?,
        ];
        // Set before anything is installed, so that `unbind` undoes a binding
        // that failed half way.
        self.bound = Some(Bound {
            maps,
            slots: 0,
            doorbell: objects.doorbell,
        });
        let result = self.install(objects.wakeup);
        if result.is_err() {
            self.unbind();
        }
        result
    }

    fn install(&mut self, wakeup: EventFd) -> Result<(), NexusError> {
        let doorbell_addr = self.doorbell_addr();
        let bound = self.bound.as_mut().expect("bind sets it before install");
        let ctrl = self.config.ctrl_size;
        // A guest write to the read-only slot leaves the guest as an MMIO
        // write to an address without a device, which is dropped.
        let slots = [
            (self.ctrl_addr, 0),
            (self.ctrl_addr + ctrl, KVM_MEM_READONLY),
            (self.shared_addr, 0),
        ];
        for (index, (map, (addr, flags))) in (0..).zip(bound.maps.iter().zip(slots)) {
            set_slot(&self.vm, self.slot + index, addr, map.len, map.addr, flags)?;
            bound.slots = index + 1;
        }
        self.vm
            .fd()
            .register_ioevent(&bound.doorbell, &doorbell_addr, NoDatamatch)
            .map_err(NexusError::Doorbell)?;
        // Last, so that the peer can interrupt the guest only when the rest
        // is in place. If the vector is unmasked this registers the irqfd,
        // and KVM then delivers an event that is already pending in `wakeup`.
        let vectors = Arc::get_mut(&mut self.msix.vectors).expect("the vector group is not shared");
        vectors.vectors[0]
            .set_event_fd(self.vm.fd(), wakeup)
            .map_err(NexusError::Interrupt)?;
        info!(
            "nexus {}: bound; slot {} own control {:#x}, slot {} peer control {:#x} read-only, \
             slot {} shared {:#x}",
            self.config.id,
            self.slot,
            slots[0].0,
            self.slot + 1,
            slots[1].0,
            self.slot + 2,
            slots[2].0
        );
        Ok(())
    }

    /// Removes the doorbell and the memory slots, then the mappings, and
    /// takes the MSI-X vector off the wakeup event.
    fn unbind(&mut self) {
        let Some(bound) = self.bound.take() else {
            return;
        };
        // An error is ignored: after a binding that failed half way, the
        // doorbell may not be registered.
        let _ =
            self.vm
                .fd()
                .unregister_ioevent(&bound.doorbell, &self.doorbell_addr(), NoDatamatch);
        for (index, map) in (0..).zip(bound.maps) {
            // Invariant: a mapping is unmapped only after its slot is gone.
            // A slot that outlived its mapping would show the guest whatever
            // this process maps at that address next, so a mapping whose
            // slot cannot be deleted stays. A slot of size zero deletes it.
            if index < bound.slots
                && let Err(err) = set_slot(&self.vm, self.slot + index, 0, 0, 0, 0)
            {
                error!(
                    "nexus {}: cannot delete memory slot {}, so its mapping stays: {err}",
                    self.config.id,
                    self.slot + index
                );
                std::mem::forget(map);
            }
        }
        // The former peer still holds the wakeup event. The vector moves to
        // an event that nobody else has, so that it cannot interrupt the
        // guest any more.
        let vectors = Arc::get_mut(&mut self.msix.vectors).expect("the vector group is not shared");
        let moved = EventFd::new(libc::EFD_NONBLOCK)
            .map_err(InterruptError::Io)
            .and_then(|event| vectors.vectors[0].set_event_fd(self.vm.fd(), event));
        if let Err(err) = moved {
            error!(
                "nexus {}: the vector stays on the wakeup event of the former peer: {err}",
                self.config.id
            );
        }
    }

    fn doorbell_addr(&self) -> IoEventAddress {
        IoEventAddress::Mmio(self.regs_addr + REG_DOORBELL)
    }
}

/// The registers of an endpoint. `config` was checked: its id fits.
pub(super) fn registers(config: &NexusConfig) -> [u8; REGS_LEN] {
    let mut regs = [0; REGS_LEN];
    regs[REG_CTRL_SIZE..][..8].copy_from_slice(&config.ctrl_size.to_le_bytes());
    regs[REG_SHARED_SIZE..][..8].copy_from_slice(&config.shared_size.to_le_bytes());
    regs[REG_ID..][..config.id.len()].copy_from_slice(config.id.as_bytes());
    regs
}

/// Sets KVM memory slot `slot`. A size of zero deletes it.
fn set_slot(
    vm: &KvmVm,
    slot: u32,
    guest_phys_addr: u64,
    memory_size: u64,
    userspace_addr: u64,
    flags: u32,
) -> Result<(), NexusError> {
    vm.set_user_memory_region(kvm_userspace_memory_region {
        slot,
        guest_phys_addr,
        memory_size,
        userspace_addr,
        flags,
    })
    .map_err(NexusError::Slot)
}

impl Drop for NexusDevice {
    fn drop(&mut self) {
        self.unbind();
    }
}

impl PciDevice for NexusDevice {
    fn write_config_register(
        &mut self,
        reg_idx: u16,
        offset: u8,
        data: &[u8],
    ) -> Option<Arc<Barrier>> {
        if (BAR0_REG_IDX..BAR0_REG_IDX + u16::from(NUM_BAR_REGS)).contains(&reg_idx) {
            // The guest sizes a BAR by writing ones and reading back, so the
            // register takes the write. The regions do not follow a new
            // address: this runs on a vCPU thread, whose seccomp filter does
            // not allow moving a memory slot. Linux keeps the addresses it
            // finds, which are inside the PCI window.
            let bar = u8::try_from(reg_idx - BAR0_REG_IDX).expect("checked to be below 6");
            self.bars.write(bar, offset, data);
        } else {
            // The MSI-X enable and function mask bits are in this register.
            if reg_idx * 4 == self.msix_cap {
                self.msix.write_msg_ctl_register(offset, data);
            }
            self.configuration
                .write_config_register(reg_idx, offset, data);
        }
        None
    }

    fn read_config_register(&mut self, reg_idx: u16) -> u32 {
        if (BAR0_REG_IDX..BAR0_REG_IDX + u16::from(NUM_BAR_REGS)).contains(&reg_idx) {
            let bar = u8::try_from(reg_idx - BAR0_REG_IDX).expect("checked to be below 6");
            let mut value = [0; 4];
            self.bars.read(bar, 0, &mut value);
            u32::from_le_bytes(value)
        } else {
            self.configuration.read_reg(reg_idx)
        }
    }

    fn read_bar(&mut self, _base: u64, offset: u64, data: &mut [u8]) {
        let (table, pba) = (u64::from(MSIX_TABLE_OFFSET), u64::from(MSIX_PBA_OFFSET));
        if offset >= pba {
            self.msix.read_pba(offset - pba, data);
        } else if offset >= table {
            self.msix.read_table(offset - table, data);
        } else {
            // Check on guest data: the offset and length of the access. A
            // read that is not inside the registers leaves `data` as it
            // arrived, which is zeroed.
            let start = u64_to_usize(offset);
            if let Some(regs) = self.regs.get(start..start + data.len()) {
                data.copy_from_slice(regs);
            }
        }
    }

    fn write_bar(&mut self, _base: u64, offset: u64, data: &[u8]) -> Option<Arc<Barrier>> {
        // The MSI-X table is all the guest can write. A doorbell write gets
        // here only while the endpoint is unbound, and is dropped; once it is
        // bound, KVM signals the doorbell event without leaving the kernel.
        let (table, pba) = (u64::from(MSIX_TABLE_OFFSET), u64::from(MSIX_PBA_OFFSET));
        if (table..pba).contains(&offset) {
            self.msix.write_table(offset - table, data);
        }
        None
    }
}

impl BusDevice for NexusDevice {
    fn read(&mut self, base: u64, offset: u64, data: &mut [u8]) {
        self.read_bar(base, offset, data)
    }

    fn write(&mut self, base: u64, offset: u64, data: &[u8]) -> Option<Arc<Barrier>> {
        self.write_bar(base, offset, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::tests::default_vmm_with_pci;

    #[test]
    fn nexus_bars_match_bridge_windows() {
        let vmm = default_vmm_with_pci();
        let vm = vmm.vm.as_kvm().unwrap();
        let config = NexusConfig {
            id: "c1".into(),
            ctrl_size: crate::arch::host_page_size() as u64,
            shared_size: 2 << 20,
        };
        let device = NexusDevice::new(vm, config, PciSBDF::new(0, 0, 1, 0)).unwrap();
        let alloc = vm.resource_allocator();
        let low = alloc.mmio32_memory.base()..=alloc.mmio32_memory.end();
        let high = alloc.mmio64_memory.base()..=alloc.mmio64_memory.end();
        drop(alloc);
        assert!(low.contains(&device.regs_addr));
        assert!(high.contains(&device.ctrl_addr));
        assert!(high.contains(&device.shared_addr));
    }
}
