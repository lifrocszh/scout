use postgres::error::SqlState;
use std::io;
use std::string::String;

#[derive(Debug, Clone)]
pub(crate) struct Error {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) exit_code: i32,
}

impl Error {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_configuration".into(),
            message: message.into(),
            exit_code: 2,
        }
    }

    pub(crate) fn fetch(message: impl Into<String>) -> Self {
        Self {
            code: "fetch_failed".into(),
            message: message.into(),
            exit_code: 1,
        }
    }

    pub(crate) fn storage(message: impl Into<String>) -> Self {
        Self {
            code: "storage_failed".into(),
            message: message.into(),
            exit_code: 1,
        }
    }

    pub(crate) fn safety(message: impl Into<String>) -> Self {
        Self {
            code: "safety_cap".into(),
            message: message.into(),
            exit_code: 1,
        }
    }

    pub(crate) fn stale_lease(message: impl Into<String>) -> Self {
        Self {
            code: "stale_lease".into(),
            message: message.into(),
            exit_code: 1,
        }
    }

    pub(crate) fn not_ready(message: impl Into<String>) -> Self {
        Self {
            code: "not_ready".into(),
            message: message.into(),
            exit_code: 3,
        }
    }

    /// A failed PostgreSQL operation. Lost connections, conflicts with other transactions and
    /// server shutdown or overload are transient; every other error is fatal.
    pub(crate) fn database(context: &str, error: &postgres::Error) -> Self {
        let mut message = format!("{context}: {error}");
        if let Some(database) = error.as_db_error() {
            message.push_str(&format!(
                " ({}: {})",
                database.code().code(),
                database.message()
            ));
        }
        let transient = match error.code() {
            Some(state) => is_transient_state(state),
            None => error.is_closed() || is_connection_error(error),
        };
        if transient {
            Self {
                code: "storage_unavailable".into(),
                message,
                exit_code: 1,
            }
        } else {
            Self::storage(message)
        }
    }

    pub(crate) fn is_transient(&self) -> bool {
        self.code == "storage_unavailable"
    }
}

fn is_transient_state(state: &SqlState) -> bool {
    const TRANSIENT: [SqlState; 9] = [
        SqlState::T_R_SERIALIZATION_FAILURE,
        SqlState::T_R_DEADLOCK_DETECTED,
        SqlState::LOCK_NOT_AVAILABLE,
        SqlState::QUERY_CANCELED,
        SqlState::ADMIN_SHUTDOWN,
        SqlState::CRASH_SHUTDOWN,
        SqlState::CANNOT_CONNECT_NOW,
        SqlState::IDLE_SESSION_TIMEOUT,
        SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
    ];
    // Classes 08 (connection exception) and 53 (insufficient resources).
    TRANSIENT.contains(state) || matches!(state.code().get(..2), Some("08" | "53"))
}

/// Reading, writing or opening the connection failed, unlike an unusable setting or reply.
fn is_connection_error(error: &postgres::Error) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<io::Error>())
        .is_some_and(|source| {
            !matches!(
                source.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_retryable_sql_states_are_transient() {
        for code in [
            "08006", "40001", "40P01", "53100", "53300", "55P03", "57014", "57P01", "57P02",
            "57P03",
        ] {
            assert!(is_transient_state(&SqlState::from_code(code)), "{code}");
        }
        for code in [
            "22P02", "23505", "28P01", "3D000", "42601", "42P01", "XX001",
        ] {
            assert!(!is_transient_state(&SqlState::from_code(code)), "{code}");
        }
    }
}
