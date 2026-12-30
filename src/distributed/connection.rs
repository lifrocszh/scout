//! PostgreSQL connections that notice a lost server, and statements that cannot wait forever.
use crate::error::Error;
use postgres::{Client, Config, NoTls};
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a peer may stay silent on the network before the connection is given up. The
/// system defaults are two hours for an idle connection and about 15 minutes for a busy one.
const PEER_TIMEOUT: Duration = Duration::from_secs(30);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
/// Far above any statement of a running crawl; reached by one that waits for a stuck lock.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// How to open a connection, kept so that a closed one can be replaced.
pub(super) struct Connector {
    config: Config,
    bounded_statements: bool,
}

impl Connector {
    /// Settings in the database URL win over the limits added here.
    pub(super) fn new(database_url: &str) -> Result<Self, postgres::Error> {
        let mut config = database_url.parse::<Config>()?;
        let defaults = Config::new();
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(CONNECT_TIMEOUT);
        }
        if config.get_tcp_user_timeout().is_none() {
            config.tcp_user_timeout(PEER_TIMEOUT);
        }
        if config.get_keepalives_idle() == defaults.get_keepalives_idle() {
            config.keepalives_idle(PEER_TIMEOUT / 2);
        }
        if config.get_keepalives_interval().is_none() {
            config.keepalives_interval(KEEPALIVE_INTERVAL);
        }
        if config.get_keepalives_retries().is_none() {
            config.keepalives_retries(3);
        }
        Ok(Self {
            config,
            bounded_statements: false,
        })
    }

    /// Cancel statements after [`STATEMENT_TIMEOUT`], unless the URL, role or database sets its
    /// own `statement_timeout`. Not for maintenance commands, whose statements may run for long.
    pub(super) fn bounded_statements(mut self) -> Self {
        self.bounded_statements = true;
        self
    }

    pub(super) fn connect(&self, context: &str) -> Result<Client, Error> {
        let mut client = self
            .config
            .connect(NoTls)
            .map_err(|error| Error::database(context, &error))?;
        if self.bounded_statements {
            client
                .execute(
                    "SELECT set_config('statement_timeout', $1, false)
                     WHERE current_setting('statement_timeout') = '0'",
                    &[&STATEMENT_TIMEOUT.as_millis().to_string()],
                )
                .map_err(|error| Error::database(context, &error))?;
        }
        Ok(client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_silent_server_is_given_up_unless_the_url_says_otherwise() {
        let defaults = Connector::new("postgres://db/scout").unwrap().config;
        assert_eq!(defaults.get_connect_timeout(), Some(&CONNECT_TIMEOUT));
        assert_eq!(defaults.get_tcp_user_timeout(), Some(&PEER_TIMEOUT));
        assert_eq!(defaults.get_keepalives_idle(), PEER_TIMEOUT / 2);

        let own = Connector::new(
            "postgres://db/scout?connect_timeout=1&tcp_user_timeout=2&keepalives_idle=3",
        )
        .unwrap()
        .config;
        assert_eq!(own.get_connect_timeout(), Some(&Duration::from_secs(1)));
        assert_eq!(own.get_tcp_user_timeout(), Some(&Duration::from_secs(2)));
        assert_eq!(own.get_keepalives_idle(), Duration::from_secs(3));
    }

    #[test]
    #[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
    fn postgres_bounded_statements_do_not_wait_forever_for_a_lock() {
        let url = std::env::var("SCOUT_TEST_DATABASE_URL")
            .expect("set SCOUT_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let timeout = |client: &mut Client| -> String {
            client
                .query_one("SHOW statement_timeout", &[])
                .unwrap()
                .get(0)
        };
        let mut maintenance = Connector::new(&url).unwrap().connect("test").unwrap();
        assert_eq!(timeout(&mut maintenance), "0");
        let mut bounded = Connector::new(&url)
            .unwrap()
            .bounded_statements()
            .connect("test")
            .unwrap();
        assert_eq!(timeout(&mut bounded), "30s");

        let mut connector = Connector::new(&url).unwrap().bounded_statements();
        connector.config.options("-c statement_timeout=200");
        let mut client = connector.connect("test").unwrap();
        assert_eq!(timeout(&mut client), "200ms");
        maintenance
            .execute("SELECT pg_advisory_lock(7302)", &[])
            .unwrap();
        let error = client
            .execute("SELECT pg_advisory_lock(7302)", &[])
            .map_err(|error| Error::database("lock", &error))
            .unwrap_err();
        assert!(error.is_transient(), "{}", error.message);
        assert_eq!(timeout(&mut client), "200ms");
    }
}
