use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ProtofishConfig {
    pub max_datagram_size: usize,
    pub keepalive_interval: Option<Duration>,
    pub keepalive_timeout: Option<Duration>,
    pub max_retransmission_buffer_size: usize,
    pub initial_backpressure_credits: u32,
    pub xfer_credit_request_interval: Option<Duration>,
    pub xfer_credit_update_batch_size: Option<u32>,
    pub ack_interval: Option<Duration>,
}

impl Default for ProtofishConfig {
    fn default() -> Self {
        Self {
            max_datagram_size: 1200,
            keepalive_interval: Some(Duration::from_secs(15)),
            keepalive_timeout: Some(Duration::from_secs(45)),
            max_retransmission_buffer_size: 4096,
            initial_backpressure_credits: 64,
            xfer_credit_request_interval: Some(Duration::from_secs(1)),
            xfer_credit_update_batch_size: Some(16),
            ack_interval: Some(Duration::from_millis(50)),
        }
    }
}

pub type Config = ProtofishConfig;

pub fn validate_config(config: &Config) -> std::result::Result<(), String> {
    if config.max_datagram_size == 0 {
        return Err("max_datagram_size must be greater than 0".to_string());
    }

    if let (Some(interval), Some(timeout)) = (config.keepalive_interval, config.keepalive_timeout)
        && timeout < interval
    {
        return Err(
            "keepalive_timeout must be greater than or equal to keepalive_interval".to_string(),
        );
    }

    if config.max_retransmission_buffer_size == 0 {
        return Err("max_retransmission_buffer_size must be greater than 0".to_string());
    }

    Ok(())
}
