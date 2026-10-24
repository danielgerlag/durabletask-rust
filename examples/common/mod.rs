use durabletask::Connection;

pub fn connection() -> Result<Connection, Box<dyn std::error::Error>> {
    let endpoint = std::env::var("DTS_ENDPOINT")?;
    let hub = std::env::var("DTS_TASK_HUB")?;
    if endpoint.starts_with("https://") {
        #[cfg(feature = "azure")]
        return Ok(Connection::azure(
            endpoint,
            hub,
            azure_identity::DeveloperToolsCredential::new(None)?,
        )?);
        #[cfg(not(feature = "azure"))]
        return Err("enable the azure feature for an HTTPS scheduler endpoint".into());
    }
    Ok(Connection::emulator(endpoint, hub)?)
}
