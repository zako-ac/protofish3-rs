#[derive(Debug, thiserror::Error)]
pub enum ProtofishError {
    #[error("Unreachable code path hit: {0}")]
    Unreachable(String),
}

pub type Error = ProtofishError;
pub type Result<T> = std::result::Result<T, Error>;
