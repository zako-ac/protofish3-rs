#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XferState {
    Transfering,
    Finalizing,
    Done,
}

impl XferState {
    pub fn is_active(self) -> bool {
        !matches!(self, XferState::Done)
    }

    pub fn can_send_data(self) -> bool {
        matches!(self, XferState::Transfering)
    }

    pub fn can_retrans(self) -> bool {
        matches!(self, XferState::Transfering | XferState::Finalizing)
    }
}
