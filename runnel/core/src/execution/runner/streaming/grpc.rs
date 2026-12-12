//! Opening the gRPC call of a streaming stream whose form is `grpc`.
//!
//! The stream's own requester builds the endpoint and the metadata, so the credentials, the
//! secret rules in URLs and headers, the authenticators and the run's request budget apply as
//! they do for a request over HTTP. Only the origin of the resulting URL is used (the method is
//! in the `grpc` block), and the request message is the manifest's template with the committed
//! position in it. The transport receives one fully evaluated [`GrpcCall`].
use super::super::super as execution;
use super::RunnerLink;
use crate::expression::Context;
use crate::streaming::FeedError;
use execution::pagination::PageState;
use execution::{
    Clock, ExecutionError, GrpcCall, GrpcKeepAlive, GrpcMessages, HttpPort, RecordSink, safe_url,
};
use serde_json::Value;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized>
    RunnerLink<'_, '_, '_, '_, '_, H, C, S>
{
    pub(super) fn open_grpc_call(
        &mut self,
        from: Option<&str>,
    ) -> Result<Box<dyn GrpcMessages>, FeedError> {
        let host = FeedError::Host;
        let Some(grpc) = self.settings.grpc.as_ref() else {
            return Err(host(ExecutionError::Configuration));
        };
        let runner = &mut *self.runner;
        let stream = self.window.stream;
        let mut state = self.window.state.clone();
        match from {
            Some(position) => {
                state.insert("token".into(), Value::String(position.to_owned()));
            }
            None => {
                state.remove("token");
            }
        }
        let context = Context {
            config: &runner.config,
            partition: self.window.partition,
            interval: self.interval,
            state: &state,
            now: runner.now,
        };
        let schema = grpc.schema().map_err(host)?;
        let message = grpc.request(&context, from).map_err(host)?;
        let mut request = stream
            .request(&context, &PageState::default(), None)
            .map_err(host)?;
        // The same admission as every other request: the credential, the rate budget, the
        // run's limits. The connection counts as one request of the run.
        loop {
            runner
                .authorize(stream.auth.as_ref(), &mut request)
                .map_err(host)?;
            match runner
                .acquire_call(&mut request, stream.auth.as_ref())
                .map_err(host)?
            {
                execution::auth::CachedAuthorization::Ready(_) => {}
                execution::auth::CachedAuthorization::RefreshRequired => continue,
            }
            runner.before_effect().map_err(host)?;
            runner
                .usage
                .reserve_request(runner.limits.requests)
                .map_err(host)?;
            break;
        }
        runner.report.requests += 1;
        // Only the origin is used: the scheme, the host and the port.
        let url = safe_url(&request.url).map_err(host)?;
        let origin = url.origin().ascii_serialization();
        let call = GrpcCall {
            url: origin,
            metadata: request
                .headers
                .into_iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), value))
                .collect(),
            method: grpc.method.clone(),
            schema,
            request: message,
            max_message_bytes: self.settings.max_event_bytes,
            connect_timeout: grpc.connect_timeout,
            deadline: grpc.deadline,
            keep_alive: grpc
                .keep_alive
                .map(|(interval, timeout)| GrpcKeepAlive { interval, timeout }),
        };
        runner.http.open_grpc_stream(&call).map_err(FeedError::from)
    }
}
