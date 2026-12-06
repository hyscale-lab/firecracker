// SPDX-License-Identifier: Apache-2.0

use serde::de::DeserializeOwned;
use vmm::rpc_interface::VmmAction;
use vmm::vmm_config::nexus::{NexusBindConfig, NexusConfig, NexusRelayConfig};

use super::super::parsed_request::{ParsedRequest, RequestError, checked_id};
use super::{Body, StatusCode};

/// `PUT /nexus/{id}`: declares a channel endpoint.
pub(crate) fn parse_put_nexus(
    body: &Body,
    id_from_path: Option<&str>,
) -> Result<ParsedRequest, RequestError> {
    let config = parse(body, id_from_path, |config: &NexusConfig| &config.id)?;
    Ok(ParsedRequest::new_sync(VmmAction::InsertNexusDevice(
        config,
    )))
}

/// `PATCH /nexus/{id}`: binds a channel endpoint.
pub(crate) fn parse_patch_nexus(
    body: &Body,
    id_from_path: Option<&str>,
) -> Result<ParsedRequest, RequestError> {
    let bind = parse(body, id_from_path, |bind: &NexusBindConfig| &bind.id)?;
    Ok(ParsedRequest::new_sync(VmmAction::BindNexusDevice(bind)))
}

/// `PUT /nexus-relay`: creates the relay of this process.
pub(crate) fn parse_put_nexus_relay(body: &Body) -> Result<ParsedRequest, RequestError> {
    let config = serde_json::from_slice::<NexusRelayConfig>(body.raw())?;
    Ok(ParsedRequest::new_sync(VmmAction::CreateNexusRelay(
        config,
    )))
}

/// Parses a body that names its endpoint, which must be the one in the path.
fn parse<T: DeserializeOwned>(
    body: &Body,
    id_from_path: Option<&str>,
    id_of: fn(&T) -> &str,
) -> Result<T, RequestError> {
    let id = checked_id(id_from_path.ok_or(RequestError::EmptyID)?)?;
    let parsed = serde_json::from_slice::<T>(body.raw())?;
    if id_of(&parsed) != id {
        return Err(RequestError::Generic(
            StatusCode::BadRequest,
            "The id from the path does not match the id from the body!".to_string(),
        ));
    }
    Ok(parsed)
}
