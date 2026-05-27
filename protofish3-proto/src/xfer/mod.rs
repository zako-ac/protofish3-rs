pub mod gap_tracker;
pub mod receiver;
pub mod retrans_buffer;
pub mod sender;
pub mod state;

pub use gap_tracker::GapTracker;
pub use receiver::XferReceiver;
pub use retrans_buffer::RetransBuffer;
pub use sender::XferSender;
pub use state::XferState;

use crate::config::ProtofishConfig;
use crate::types::{Direction, XferMode};

pub struct Xfer {
    pub direction: Direction,
    pub mode: XferMode,
    pub state: XferState,
    pub sender: Option<XferSender>,
    pub receiver: Option<XferReceiver>,
}

impl Xfer {
    pub fn new_outbound(mode: XferMode, config: &ProtofishConfig) -> Self {
        Self {
            direction: Direction::Outbound,
            mode,
            state: XferState::Transfering,
            sender: Some(XferSender::new(mode, config)),
            receiver: None,
        }
    }

    pub fn new_inbound(mode: XferMode, config: &ProtofishConfig) -> Self {
        Self {
            direction: Direction::Inbound,
            mode,
            state: XferState::Transfering,
            sender: None,
            receiver: Some(XferReceiver::new(mode, config)),
        }
    }
}
