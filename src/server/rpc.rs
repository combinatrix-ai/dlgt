use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::Daemon;
use crate::error::{Code, WithCode, fail};
use crate::ops::launch::SessionLaunchFailure;
use crate::ops::{provider_qualified, public_session_locked};
use crate::paths;
use crate::protocol::{Request, Response, SessionRecord};
use crate::requests::{ProviderRequest, RequestKind, RequestRecord};
use crate::server::receipts::validate_request_id;
use crate::state::SessionKey;

#[derive(Debug)]
pub(crate) struct ActionHint {
    pub(crate) message: String,
    pub(crate) action: String,
}

impl std::fmt::Display for ActionHint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ActionHint {}

fn read_rpc_line(stream: &UnixStream) -> Result<Option<String>> {
    let mut line = String::new();
    let bytes_read = BufReader::new(stream.try_clone()?)
        .read_line(&mut line)
        .context("failed to read RPC request")?;
    if bytes_read == 0 {
        Ok(None)
    } else {
        Ok(Some(line))
    }
}

impl Daemon {
    pub(super) fn handle_connection(&self, mut stream: UnixStream) -> Result<()> {
        let Some(line) = read_rpc_line(&stream)? else {
            // A probe may connect only to check whether the socket is live and
            // close before sending a frame. This is normal EOF, not malformed
            // JSON, and must not produce a malformed-frame/Broken pipe log.
            return Ok(());
        };
        let request = match serde_json::from_str::<Request>(&line) {
            Ok(request) => request,
            Err(error) => {
                write_response(
                    &mut stream,
                    &Response::error("unknown", "INVALID_ARGUMENT", error.to_string()),
                )?;
                return Ok(());
            }
        };

        if request.id_too_long() {
            return write_response(
                &mut stream,
                &Response::error(
                    request.short_id(),
                    "INVALID_ARGUMENT",
                    format!(
                        "request id must be at most {} bytes",
                        crate::protocol::MAX_REQUEST_ID_LEN
                    ),
                ),
            );
        }
        let response = match self.dispatch(&request.method, &request.params) {
            Ok(result) => Response::ok(request.id, result).with_info(self.update_notice()),
            Err(error) => {
                if let Some(failure) = error.downcast_ref::<SessionLaunchFailure>() {
                    failure.response(request.id)
                } else {
                    let mut response =
                        Response::error(request.id, classify_error(&error), format!("{error:#}"));
                    if let Some(action) = error.downcast_ref::<ActionHint>()
                        && let Some(rpc_error) = response.error.as_mut()
                    {
                        rpc_error.action = Some(action.action.clone());
                    }
                    response
                }
            }
        };
        let mut response = response;
        if let Some(error) = response.error.as_mut() {
            if let Some(correlation_id) =
                request.params.get("correlation_id").and_then(Value::as_str)
            {
                error.correlation_id = Some(correlation_id.to_owned());
            }
            if error.code == "SESSION_NOT_RUNNING" {
                error.hint = Some("retry with --resume using the same session_id".to_owned());
            }
            if (error.code == "SESSION_NOT_RUNNING"
                || matches!(
                    request.method.as_str(),
                    "session.send" | "session.fetch" | "session.cancel" | "session.answer"
                ))
                && let Some(selector) = request.params.get("session").and_then(Value::as_str)
            {
                if let Some((key, session, published)) = self.hub.with(|state| {
                    let key = state.resolve(selector)?;
                    Some((key, state.session(key)?, state.is_published(key)))
                }) {
                    if published {
                        error.session_id = Some(session.id.clone());
                    } else {
                        error.launch_id = Some(session.id.clone());
                    }
                    error.session_state = Some(session.state.public_name().to_owned());
                    if error.code == "SESSION_BLOCKED" && error.session_id.is_some() {
                        self.describe_blocked(key, &session, error);
                    }
                } else if !selector.starts_with("internal:")
                    && selector
                        .split_once(':')
                        .is_some_and(|(agent, id)| provider_qualified(agent, id))
                {
                    error.session_id = Some(selector.to_owned());
                }
            }
        }
        write_response(&mut stream, &response)
    }

    /// Name the pending Requests and the command that answers the first one.
    fn describe_blocked(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        error: &mut crate::protocol::RpcError,
    ) {
        let pending = self.hub.with(|state| state.pending_requests(key));
        let Some(first) = pending.first() else { return };
        let answer = answer_action(first);
        error.action = Some(format!("dlgt answer {} {} {answer}", session.id, first.id));
        error.request_ids = Some(pending.iter().map(|request| request.id.clone()).collect());
    }

    fn dispatch(&self, method: &str, params: &Value) -> Result<Value> {
        // A panic inside the Hub, for the integration regressions only.
        #[cfg(debug_assertions)]
        if std::env::var("DLGT_TEST_PANIC_IN_HUB").is_ok_and(|target| target == method) {
            self.hub
                .with(|_| panic!("injected panic inside the Hub while serving {method}"));
        }
        // The same, while the Session's provider projection is lent out.
        #[cfg(debug_assertions)]
        if std::env::var("DLGT_TEST_PANIC_IN_PROJECTION").is_ok_and(|target| target == method) {
            let selector = params
                .get("session")
                .and_then(Value::as_str)
                .unwrap_or_default();
            self.hub.with(|state| -> Option<()> {
                let key = state.resolve(selector)?;
                let generation = state.runtime_generation(key)?;
                state.with_projection(
                    key,
                    generation,
                    |whole| Some(whole),
                    |_, _| {
                        panic!(
                            "injected panic inside a provider projection while serving {method}"
                        );
                    },
                )
            });
        }
        match method {
            "server.ping" => Ok(json!({
                "ok": true,
                "version": env!("CARGO_PKG_VERSION"),
                "socket": paths::socket_path()?,
            })),
            "server.stop" => {
                self.request_shutdown();
                Ok(json!({"stopping": true}))
            }
            "session.create" => {
                validate_request_id(params)?;
                self.accept_once(params, |params| self.create_session(params))
            }
            "session.restart" => self.restart_session(params),
            "session.list" => {
                let include_all = params.get("all").and_then(Value::as_bool).unwrap_or(false);
                Ok(Value::Array(self.hub.with(|state| {
                    state
                        .list_sessions()
                        .into_iter()
                        .filter(|(key, session)| {
                            state.is_published(*key)
                                && (include_all || !session.state.is_terminal())
                        })
                        .map(|(key, session)| public_session_locked(state, key, &session))
                        .collect()
                })))
            }
            "session.read" => self.read_session(params),
            "session.stop" => self.stop_session(params),
            "session.send" => {
                validate_request_id(params)?;
                let flag = |name: &str| params.get(name).and_then(Value::as_bool).unwrap_or(false);
                if flag("resume") && flag("steer") {
                    fail!(
                        InvalidArgument,
                        "invalid send: --steer and --resume are mutually exclusive"
                    );
                }
                if flag("interrupt") && !flag("steer") {
                    fail!(InvalidArgument, "--interrupt requires --steer");
                }
                self.accept_once(params, |params| {
                    if flag("resume") {
                        self.resume_session(params)
                    } else if flag("interrupt") {
                        self.steer_interrupt(params)
                    } else if flag("steer") {
                        self.steer_turn(params)
                    } else {
                        self.submit_turn(params)
                    }
                })
            }
            "session.answer" => self.answer_request(params),
            "session.fetch" => self.fetch(params),
            "session.cancel" => self.cancel_session(params),
            "model.list" => self.list_models(params),
            _ => fail!(InvalidArgument, "unknown method {method:?}"),
        }
    }
}

pub(crate) fn params_string<'a>(params: &'a Value, name: &str) -> Result<&'a str> {
    params
        .get(name)
        .and_then(Value::as_str)
        .with_context(|| format!("missing string parameter {name:?}"))
        .code(Code::InvalidArgument)
}

/// Bounds for caller strings that every `fetch` repeats in the Session
/// bucket. With them the bucket stays small enough that a blocked Session's
/// minimum Request still fits under the hard response limit.
pub(crate) const SESSION_METADATA_LIMITS: [(&str, usize); 5] = [
    ("title", 200),
    ("alias", 64),
    ("model", 128),
    ("effort", 32),
    ("cwd", 4096),
];

pub(crate) fn validate_session_metadata(params: &Value) -> Result<()> {
    for (name, limit) in SESSION_METADATA_LIMITS {
        if let Some(value) = params.get(name).and_then(Value::as_str)
            && value.chars().count() > limit
        {
            fail!(
                InvalidArgument,
                "invalid {name}: at most {limit} characters"
            );
        }
    }
    Ok(())
}

pub(crate) fn validate_alias(alias: &str) -> Result<()> {
    if !alias.starts_with('@') || alias.len() < 2 {
        fail!(InvalidArgument, "session alias must look like @name");
    }
    if alias.contains('#') {
        fail!(
            InvalidArgument,
            "session alias must not contain reserved '#' characters"
        );
    }
    Ok(())
}

fn write_response(stream: &mut impl Write, response: &Response) -> Result<()> {
    serde_json::to_writer(&mut *stream, response).context("failed to encode RPC response")?;
    stream.write_all(b"\n")?;
    stream.flush()?;
    Ok(())
}

pub(crate) fn classify_error(error: &anyhow::Error) -> &'static str {
    if error.downcast_ref::<ActionHint>().is_some() {
        "UNSUPPORTED"
    } else {
        crate::error::code_of(error).map_or("INTERNAL", Code::as_str)
    }
}

fn answer_action(request: &RequestRecord) -> &'static str {
    match (&request.draft.kind, &request.draft.provider) {
        (
            _,
            ProviderRequest::CodexElicitation { form: true, .. }
            | ProviderRequest::AcpElicitation { .. },
        ) => "--json <OBJECT>",
        (RequestKind::Approval, _) => "--allow|--deny",
        (RequestKind::Question, _) => "--text <TEXT>|--choice <N>",
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use super::{read_rpc_line, validate_alias};

    #[test]
    fn a_peer_that_closes_before_an_rpc_is_quiet_eof() {
        let (server, peer) = UnixStream::pair()
            .unwrap_or_else(|error| panic!("failed to create test socket pair: {error}"));
        drop(peer);
        let request = read_rpc_line(&server)
            .unwrap_or_else(|error| panic!("failed to read peer EOF: {error:#}"));
        assert!(request.is_none());
    }

    #[test]
    fn archive_separator_is_reserved_in_aliases() {
        assert!(validate_alias("@worker").is_ok());
        assert!(validate_alias("@worker#old").is_err());
    }
}
