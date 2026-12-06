// SPDX-License-Identifier: Apache-2.0

//! Configuration of Vortex channel endpoints: `PUT /vortex/{id}` declares
//! one before boot, `PATCH /vortex/{id}` binds it before boot or at runtime.

use serde::{Deserialize, Serialize};

use super::RateLimiterConfig;
use crate::arch::host_page_size;
use crate::devices::vortex::{ID_LEN, Objects, VortexError};

/// The largest region. It keeps the BAR sizes, which are rounded up to a
/// power of two, far from overflowing.
const MAX_REGION_SIZE: u64 = 1 << 40;

/// Declares one channel endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VortexConfig {
    /// Identifier of the endpoint. The guest sees it as `/dev/vortex-<id>`.
    pub id: String,
    /// Bytes of each of the two control regions.
    pub ctrl_size: u64,
    /// Bytes of the shared region.
    pub shared_size: u64,
}

impl VortexConfig {
    /// Checks the id and the sizes, whether they come from the API or from a
    /// snapshot.
    pub fn check(&self) -> Result<(), VortexConfigError> {
        if self.id.len() >= ID_LEN {
            return Err(VortexConfigError::IdTooLong);
        }
        let page = host_page_size() as u64;
        if [self.ctrl_size, self.shared_size]
            .iter()
            .any(|size| *size == 0 || size % page != 0 || *size > MAX_REGION_SIZE)
        {
            return Err(VortexConfigError::InvalidSize);
        }
        Ok(())
    }
}

/// Binds an endpoint to the objects that the listener on `socket_path` sends:
/// one message with five descriptors, in the order of [`Objects`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VortexBindConfig {
    /// Identifier of the endpoint.
    pub id: String,
    /// Path of the Unix socket, as this process sees it.
    pub socket_path: String,
}

/// Creates the relay of this process: `PUT /vortex-relay`, while a VM runs or
/// is paused. The listener on `socket_path` sends the five objects of channel
/// 2 as it does for an endpoint, in the order of [`Objects`], seen from the
/// relay: its own control region, the guest's, the wire buffer, the event
/// that wakes the relay, the event that wakes the guest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VortexRelayConfig {
    /// Path of the Unix socket, as this process sees it.
    pub socket_path: String,
    /// Descriptors per ring of channel 2, as the guest uses it.
    pub ring_len: u32,
    /// The most connections and listeners the guest may have open at once.
    pub connections: u32,
    /// Limits the bytes and the operations of sends.
    pub send_rate_limiter: Option<RateLimiterConfig>,
    /// Limits the bytes and the operations of receives.
    pub receive_rate_limiter: Option<RateLimiterConfig>,
    /// The RDMA device of the relay. Without it the relay does TCP only.
    pub rdma: Option<VortexRdmaConfig>,
}

/// The RDMA device that a relay opens when it is created, and registers the
/// wire buffer with. The device node and the sysfs files that libibverbs
/// reads to find it must be in the jail.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VortexRdmaConfig {
    /// Name of the device, as in `/sys/class/infiniband`.
    pub device: String,
    /// Number of the device's port, from 1.
    pub port: u8,
    /// Index of the port's GID that connections use: a RoCE v2 one.
    pub gid_index: u8,
}

/// Errors of the Vortex endpoint configuration.
#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum VortexConfigError {
    /// The id of a Vortex endpoint is at most 63 bytes
    IdTooLong,
    /// A region size is a non-zero multiple of the page size, at most 1 TiB
    InvalidSize,
    /// There is no Vortex endpoint with id {0}
    NoSuchEndpoint(String),
    /// {0}
    Device(#[from] VortexError),
}

/// The endpoints declared before boot, each with the objects it was bound
/// to, if any.
#[derive(Debug, Default)]
pub struct VortexBuilder {
    /// In the order they will appear on the PCI bus.
    pub endpoints: Vec<(VortexConfig, Option<Objects>)>,
}

impl VortexBuilder {
    /// Adds an endpoint. One with the same id is replaced and loses its
    /// binding.
    pub fn insert(&mut self, config: VortexConfig) -> Result<(), VortexConfigError> {
        config.check()?;
        self.endpoints.retain(|(c, _)| c.id != config.id);
        self.endpoints.push((config, None));
        Ok(())
    }

    /// Receives the objects for an endpoint and keeps them until boot.
    pub fn bind(&mut self, bind: &VortexBindConfig) -> Result<(), VortexConfigError> {
        let (config, objects) = self
            .endpoints
            .iter_mut()
            .find(|(config, _)| config.id == bind.id)
            .ok_or_else(|| VortexConfigError::NoSuchEndpoint(bind.id.clone()))?;
        *objects = Some(Objects::receive(&bind.socket_path, config)?);
        Ok(())
    }
}
