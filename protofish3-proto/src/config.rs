use std::time::Duration;

pub struct ProtofishConfig {
    pub max_datagram_size: usize,
    pub keepalive_interval: Option<Duration>,
    pub keepalive_timeout: Option<Duration>,
    pub max_retransmission_buffer_size: usize,
    pub initial_backpressure_credits: u32,
    pub xfer_credit_request_interval: Option<Duration>,
    pub xfer_credit_update_batch_size: Option<u32>, // sends credit update every batch_size packets
    pub ack_interval: Option<Duration>,             // sends every packets if None
}

pub type Config = ProtofishConfig;

pub fn validate_config(config: &Config) -> Result<(), String> {
    if config.max_datagram_size == 0 {
        return Err("max_datagram_size must be greater than 0".to_string());
    }

    if let (Some(interval), Some(timeout)) = (config.keepalive_interval, config.keepalive_timeout) {
        if timeout < interval {
            return Err(
                "keepalive_timeout must be greater than or equal to keepalive_interval".to_string(),
            );
        }
    }

    Ok(())
}
