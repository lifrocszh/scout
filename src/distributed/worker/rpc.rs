//! Coordinator calls that outlast a lost connection, a hung answer and a coordinator restart.
//!
//! Every coordinator RPC can be repeated: grants are keyed by request ID, results by lease epoch
//! and digest, so a repetition after a lost reply finds the first outcome.
use super::*;
use std::future::Future;
use std::hash::{BuildHasher, Hasher, RandomState};
use tokio::time::Instant;
use tonic::{Code, Response, Status};

type Client = proto::coordinator_client::CoordinatorClient<tonic::transport::Channel>;

/// How long a call that is not tied to a lease keeps trying an unreachable coordinator before the
/// worker gives up, so that a coordinator that is gone for good still ends its workers.
pub(super) const OUTAGE_LIMIT: Duration = Duration::from_secs(30);
const MIN_RETRY_DELAY: Duration = Duration::from_millis(25);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(1);
/// Shortest time an ordinary call gets to answer.
const MIN_DEADLINE: Duration = Duration::from_secs(5);
/// A held call has no deadline: these pings notice a connection that died silently.
const KEEPALIVE: Duration = Duration::from_secs(10);

/// How to repeat one call.
#[derive(Clone, Copy)]
pub(super) struct Call {
    operation: &'static str,
    held: bool,
    retry_busy: bool,
    until: Option<Instant>,
}

impl Call {
    pub(super) fn new(operation: &'static str) -> Self {
        Self {
            operation,
            held: false,
            retry_busy: false,
            until: None,
        }
    }

    /// The coordinator answers when it has something to give, so there is no deadline.
    pub(super) fn held(mut self) -> Self {
        self.held = true;
        self
    }

    /// Also repeat `ResourceExhausted`, for calls where it means a full queue, not a limit.
    pub(super) fn retry_busy(mut self) -> Self {
        self.retry_busy = true;
        self
    }

    /// Repeat until this time (one attempt at least) instead of for [`OUTAGE_LIMIT`].
    pub(super) fn until(mut self, until: Instant) -> Self {
        self.until = Some(until);
        self
    }
}

/// Whether a later attempt can succeed.
pub(super) fn is_transient(status: &Status) -> bool {
    match status.code() {
        Code::Unavailable | Code::DeadlineExceeded | Code::Unknown | Code::Cancelled => true,
        // The coordinator's own `internal` is fatal. With a source, the transport made it.
        Code::Internal => std::error::Error::source(status).is_some(),
        _ => false,
    }
}

#[derive(Clone)]
pub(super) struct Coordinator {
    client: Client,
    worker_id: String,
    run_id: String,
    deadline: Duration,
    events: Arc<Mutex<Events>>,
    /// Times this worker registered again; held while it does.
    registrations: Arc<tokio::sync::Mutex<u64>>,
}

impl Coordinator {
    pub(super) async fn connect(
        endpoint: tonic::transport::Endpoint,
        worker_id: &str,
        events: Arc<Mutex<Events>>,
    ) -> Result<(Self, proto::RegisterWorkerResponse), Error> {
        let channel = endpoint
            .connect_timeout(Duration::from_secs(5))
            .http2_keep_alive_interval(KEEPALIVE)
            .keep_alive_timeout(KEEPALIVE)
            .connect()
            .await
            .map_err(|error| Error::storage(format!("connect to coordinator: {error}")))?;
        let mut coordinator = Self {
            client: Client::new(channel)
                .max_decoding_message_size(MAX_RPC_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_RPC_MESSAGE_BYTES),
            worker_id: worker_id.to_owned(),
            run_id: String::new(),
            deadline: MIN_DEADLINE,
            events,
            registrations: Arc::default(),
        };
        let registered = coordinator.register().await.map_err(|error| {
            Error::invalid(format!("coordinator protocol negotiation failed: {error}"))
        })?;
        coordinator.run_id = registered.crawl_run_id.clone();
        coordinator.deadline = MIN_DEADLINE.max(Duration::from_millis(registered.renew_after_ms));
        Ok((coordinator, registered))
    }

    /// Send `request` until the coordinator gives an answer that repeating cannot change.
    pub(super) async fn call<Req, Res, Reply>(
        &self,
        call: Call,
        request: Req,
        send: impl Fn(Client, Req) -> Reply,
    ) -> Result<Res, Status>
    where
        Req: Clone,
        Reply: Future<Output = Result<Response<Res>, Status>>,
    {
        let mut delay = MIN_RETRY_DELAY;
        let mut outage_ends = None;
        let mut reported = false;
        loop {
            let registrations = *self.registrations.lock().await;
            let started = Instant::now();
            let reply = send(self.client.clone(), request.clone());
            let result = if call.held {
                reply.await
            } else {
                self.in_time(reply).await
            };
            let mut status = match result {
                Ok(response) => return Ok(response.into_inner()),
                Err(status) => status,
            };
            // A stale lease, or a restarted coordinator that does not know this worker.
            if status.code() == Code::FailedPrecondition {
                match self.register_again(registrations).await {
                    Ok(true) => continue,
                    Ok(false) => return Err(status),
                    Err(error) => status = error,
                }
            }
            let busy = status.code() == Code::ResourceExhausted;
            if !(is_transient(&status) || busy && call.retry_busy) {
                return Err(status);
            }
            let now = Instant::now();
            // A call that was held for a while before it broke begins a new outage.
            if now - started > OUTAGE_LIMIT {
                outage_ends = None;
                delay = MIN_RETRY_DELAY;
            }
            let until = call
                .until
                .unwrap_or_else(|| *outage_ends.get_or_insert(now + OUTAGE_LIMIT));
            // A full queue is not an outage: a claim waits for as long as it takes.
            let waits_for_room = busy && call.until.is_none();
            if waits_for_room {
                outage_ends = None;
            } else if now >= until {
                return Err(status);
            }
            if !busy && !reported {
                reported = true;
                emit_shared(
                    &self.events,
                    "worker.rpc_retried",
                    "failure",
                    serde_json::json!({"worker_id": self.worker_id, "operation": call.operation, "error": status.to_string()}),
                );
            }
            let pause = jittered(delay);
            tokio::time::sleep(if waits_for_room {
                pause
            } else {
                pause.min(until - now)
            })
            .await;
            delay = (delay * 2).min(MAX_RETRY_DELAY);
        }
    }

    pub(super) async fn heartbeat(&self) -> Result<(), Status> {
        let mut client = self.client.clone();
        self.in_time(client.heartbeat(proto::WorkerRequest {
            protocol_version: PROTOCOL_VERSION,
            worker_id: self.worker_id.clone(),
        }))
        .await
        .map(|_| ())
    }

    /// Register under the same worker ID if the coordinator lost it since `seen`, so leases this
    /// worker holds stay valid. `false`: it is still registered.
    async fn register_again(&self, seen: u64) -> Result<bool, Status> {
        let mut registrations = self.registrations.lock().await;
        if *registrations != seen {
            return Ok(true);
        }
        match self.heartbeat().await {
            Ok(()) => return Ok(false),
            Err(status) if status.code() == Code::FailedPrecondition => {}
            Err(status) => return Err(status),
        }
        let registered = self.register().await?;
        if registered.crawl_run_id != self.run_id {
            return Err(Status::aborted(format!(
                "coordinator now serves crawl run {}",
                registered.crawl_run_id
            )));
        }
        *registrations += 1;
        emit_shared(
            &self.events,
            "worker.registered_again",
            "success",
            serde_json::json!({"worker_id": self.worker_id, "crawl_run_id": self.run_id}),
        );
        Ok(true)
    }

    async fn register(&self) -> Result<proto::RegisterWorkerResponse, Status> {
        let mut client = self.client.clone();
        self.in_time(client.register_worker(proto::RegisterWorkerRequest {
            worker_id: self.worker_id.clone(),
            supported_protocol_versions: vec![PROTOCOL_VERSION],
        }))
        .await
        .map(Response::into_inner)
    }

    async fn in_time<T>(
        &self,
        reply: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        tokio::time::timeout(self.deadline, reply)
            .await
            .unwrap_or_else(|_| {
                Err(Status::deadline_exceeded(format!(
                    "no answer from the coordinator within {} ms",
                    self.deadline.as_millis()
                )))
            })
    }
}

/// Between half of `delay` and all of it, so workers do not return in step after an outage.
fn jittered(delay: Duration) -> Duration {
    let random = RandomState::new().build_hasher().finish() as u32;
    delay.mul_f64(0.5 + f64::from(random) / f64::from(u32::MAX) / 2.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn coordinator(dir: &std::path::Path) -> Coordinator {
        // Never connected: the calls below answer for themselves.
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
        Coordinator {
            client: Client::new(channel),
            worker_id: "worker".into(),
            run_id: "run".into(),
            deadline: Duration::from_millis(50),
            events: Arc::new(Mutex::new(
                Events::open(dir, &new_run_id(), "worker").unwrap(),
            )),
            registrations: Arc::default(),
        }
    }

    /// Run a call whose attempts end as `answers` says (`None`: no answer), then succeed.
    async fn attempts(call: Call, answers: &[Option<Code>]) -> (Result<(), Code>, usize) {
        let dir = std::env::temp_dir().join(new_run_id());
        let sent = AtomicUsize::new(0);
        let result = coordinator(&dir)
            .call(call, (), |_, ()| {
                let answer = answers.get(sent.fetch_add(1, Ordering::Relaxed)).copied();
                async move {
                    match answer {
                        Some(Some(code)) => Err(Status::new(code, "injected")),
                        Some(None) => std::future::pending().await,
                        None => Ok(Response::new(())),
                    }
                }
            })
            .await
            .map_err(|status| status.code());
        let _ = std::fs::remove_dir_all(dir);
        (result, sent.into_inner())
    }

    #[tokio::test]
    async fn transient_errors_and_missing_answers_are_retried() {
        let answers = [Some(Code::Unavailable), None, Some(Code::Unknown)];
        assert_eq!(attempts(Call::new("t"), &answers).await, (Ok(()), 4));
    }

    #[tokio::test]
    async fn final_errors_are_not_retried() {
        for code in [
            Code::Internal,
            Code::InvalidArgument,
            Code::ResourceExhausted,
        ] {
            assert_eq!(
                attempts(Call::new("t"), &[Some(code)]).await,
                (Err(code), 1)
            );
        }
        assert_eq!(
            attempts(
                Call::new("t").retry_busy(),
                &[Some(Code::ResourceExhausted)]
            )
            .await,
            (Ok(()), 2)
        );
    }

    #[tokio::test]
    async fn retries_end_at_the_given_time() {
        let answers = [Some(Code::Unavailable); 100];
        let until = Instant::now() + Duration::from_millis(200);
        let (result, sent) = attempts(Call::new("t").until(until), &answers).await;
        assert_eq!(result, Err(Code::Unavailable));
        assert!(Instant::now() >= until);
        assert!((3..=20).contains(&sent), "{sent} attempts");
        // One attempt is made even when the time has passed.
        assert_eq!(
            attempts(Call::new("t").until(until), &[]).await,
            (Ok(()), 1)
        );
    }

    #[test]
    fn retry_delays_are_spread() {
        let delay = Duration::from_millis(1000);
        let delays: Vec<_> = (0..50).map(|_| jittered(delay)).collect();
        assert!(delays.iter().all(|d| (delay / 2..=delay).contains(d)));
        assert!(
            delays
                .iter()
                .max()
                .unwrap()
                .abs_diff(*delays.iter().min().unwrap())
                > delay / 10
        );
    }
}
