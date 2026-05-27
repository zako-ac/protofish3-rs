use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandshakeState {
    NotRequired,
    ClientSent { headers: HashMap<String, String> },
    ServerAwaiting,
    ServerReceivedAwaitingApp { headers: HashMap<String, String> },
    Completed { accepted: bool },
}

impl HandshakeState {
    pub fn is_completed(&self) -> bool {
        matches!(
            self,
            HandshakeState::NotRequired | HandshakeState::Completed { .. }
        )
    }

    pub fn accepted(&self) -> bool {
        matches!(
            self,
            HandshakeState::NotRequired | HandshakeState::Completed { accepted: true }
        )
    }
}
