mod receipts;
pub(crate) mod rpc;

use std::collections::HashMap;
use std::fs;
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::{
    FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{Code, WithCode};
use crate::protocol::{SessionRecord, TurnRecord};
use crate::providers::AgentRuntime;
use crate::reaper::Reaper;
use crate::server::receipts::ReceiptLedger;
use crate::state::{SessionKey, Store};
use crate::{paths, update};

const EMPTY_DAEMON_IDLE_TIMEOUT: Duration = Duration::from_mins(5);

fn is_stale_socket_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
    )
}

fn ownership_lock_path(socket_path: &Path) -> PathBuf {
    let mut path = socket_path.as_os_str().to_os_string();
    path.push(".lock");
    PathBuf::from(path)
}

struct DaemonLock {
    // Keeping this descriptor open holds the advisory flock for the daemon's
    // entire lifetime. The lock file itself is intentionally retained so a
    // concurrent starter always has one stable inode to lock.
    _file: fs::File,
}

impl DaemonLock {
    fn acquire(socket_path: &Path) -> Result<Self> {
        let lock_path = ownership_lock_path(socket_path);
        let file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)
            .with_context(|| {
                format!(
                    "failed to open dlgt ownership lock {}; check permissions and retry outside the sandbox",
                    lock_path.display()
                )
            })?;
        // SAFETY: flock only inspects and updates the kernel state attached to
        // this valid open file descriptor; it does not access Rust memory.
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result == -1 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                bail!(
                    "another dlgt server is starting or running (ownership lock {} is held); wait for it to exit or use a different DLGT_SOCKET",
                    lock_path.display()
                );
            }
            return Err(anyhow!(error)).with_context(|| {
                format!(
                    "failed to acquire dlgt ownership lock {}; check permissions and retry outside the sandbox",
                    lock_path.display()
                )
            });
        }
        Ok(Self { _file: file })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SocketIdentity {
    dev: u64,
    ino: u64,
}

impl SocketIdentity {
    fn from_metadata(metadata: &fs::Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
}

fn socket_identity(socket_path: &Path) -> Result<SocketIdentity> {
    fs::symlink_metadata(socket_path)
        .map(|metadata| SocketIdentity::from_metadata(&metadata))
        .with_context(|| format!("failed to inspect bound socket {}", socket_path.display()))
}

/// Remove the endpoint only when it still names the socket this daemon bound.
/// A successor or any other replacement is left untouched.
fn remove_owned_socket(socket_path: &Path, expected: SocketIdentity) -> Result<()> {
    match fs::symlink_metadata(socket_path) {
        Ok(metadata) if SocketIdentity::from_metadata(&metadata) == expected => {
            fs::remove_file(socket_path).with_context(|| {
                format!(
                    "failed to remove owned dlgt socket {} before listener release",
                    socket_path.display()
                )
            })?;
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(anyhow!(error)).with_context(|| {
                format!(
                    "cannot verify ownership of dlgt socket {}; preserving the pathname",
                    socket_path.display()
                )
            });
        }
    }
    Ok(())
}

/// Inspect the configured endpoint before binding it. Only the two errors
/// that mean "there is no listener behind this socket" authorize removing an
/// existing Unix socket. Permission and other errors are deliberately
/// returned without unlinking anything, since they may describe a live
/// daemon or a sandbox boundary rather than stale state.
fn prepare_socket_path(socket_path: &std::path::Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(socket_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            let hint = if error.kind() == std::io::ErrorKind::PermissionDenied {
                "; check socket-directory permissions and retry outside the sandbox"
            } else {
                "; inspect the path and choose another DLGT_SOCKET if needed"
            };
            return Err(anyhow!(error)).with_context(|| {
                format!(
                    "cannot inspect existing dlgt socket {}{hint}; refusing to remove it",
                    socket_path.display()
                )
            });
        }
    };
    if !metadata.file_type().is_socket() {
        bail!(
            "dlgt socket path {} is occupied by a non-socket; refusing to remove it; choose another DLGT_SOCKET or remove the path manually",
            socket_path.display()
        );
    }

    match UnixStream::connect(socket_path) {
        Ok(_) => bail!(
            "dlgt server is already running at {}",
            socket_path.display()
        ),
        Err(error) if is_stale_socket_error(&error) => match fs::remove_file(socket_path) {
            Ok(()) => Ok(()),
            Err(remove_error) if remove_error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(remove_error) => Err(anyhow!(remove_error)).with_context(|| {
                format!(
                    "stale dlgt socket {} could not be removed; refusing to bind over it; check ownership and permissions, then retry outside the sandbox if applicable",
                    socket_path.display()
                )
            }),
        },
        Err(error) => {
            let hint = if error.kind() == std::io::ErrorKind::PermissionDenied {
                "check socket-directory permissions and retry outside the sandbox"
            } else {
                "inspect the daemon owner and choose another DLGT_SOCKET if needed"
            };
            Err(anyhow!(error)).with_context(|| {
                format!(
                    "cannot connect to existing dlgt socket {}; refusing to remove it; {hint}",
                    socket_path.display()
                )
            })
        }
    }
}

fn wait_for_update_check(shutdown: &Receiver<()>, interval: Duration) -> bool {
    match shutdown.recv_timeout(interval) {
        Ok(()) | Err(RecvTimeoutError::Disconnected) => false,
        Err(RecvTimeoutError::Timeout) => true,
    }
}

fn signal_shutdown(shutting_down: &AtomicBool, shutdown: &SyncSender<()>) {
    shutting_down.store(true, Ordering::SeqCst);
    let _ = shutdown.try_send(());
}

fn spawn_update_checker(
    daemon: &Arc<Daemon>,
    shutdown: Receiver<()>,
) -> Result<std::thread::JoinHandle<()>> {
    let update_notice = Arc::clone(&daemon.update_notice);
    let update_shutdown = Arc::clone(daemon);
    std::thread::Builder::new()
        .name("dlgt-update-check".to_owned())
        .spawn(move || {
            update::run_periodic_check_loop(
                update::UPDATE_CHECK_INTERVAL,
                || update_shutdown.shutting_down.load(Ordering::SeqCst),
                |interval| wait_for_update_check(&shutdown, interval),
                || update::refresh_notice(&update_notice),
            );
        })
        .context("failed to start update check")
}

pub fn run() -> Result<()> {
    let socket_path = paths::socket_path()?;
    paths::check_socket_path(&socket_path)?;
    if let Some(parent) = socket_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let _ownership_lock = DaemonLock::acquire(&socket_path)?;
    prepare_socket_path(&socket_path)?;

    let store = Store::new();
    let reaper = Reaper::spawn()?;
    let (update_shutdown, update_wait) = mpsc::sync_channel(1);
    let daemon = Arc::new(Daemon {
        instance_id: Uuid::new_v4().simple().to_string(),
        receipts: ReceiptLedger::default(),
        store: Arc::new(Mutex::new(store)),
        submission_changed: Arc::new(Condvar::new()),
        sessions: Arc::new(RwLock::new(HashMap::new())),
        shutting_down: AtomicBool::new(false),
        update_notice: Arc::new(RwLock::new(None)),
        update_shutdown,
        reaper,
    });
    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("failed to bind {}", socket_path.display()))?;
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to secure {}", socket_path.display()))?;
    let bound_socket_identity = socket_identity(&socket_path)?;
    listener
        .set_nonblocking(true)
        .context("failed to make server socket nonblocking")?;

    let update_thread = spawn_update_checker(&daemon, update_wait)?;

    let mut empty_since = Instant::now();
    while !daemon.shutting_down.load(Ordering::SeqCst) {
        let wait_for_accept = match listener.accept() {
            Ok((stream, _address)) => {
                // A successful connect is activity from a client. Reset this
                // synchronously before handing the stream to a worker so an
                // empty-daemon timeout cannot race a request that has just
                // been accepted (including a probe that closes immediately).
                empty_since = Instant::now();
                // Accepted sockets inherit O_NONBLOCK on macOS. RPC frames
                // larger than the socket buffer otherwise fail at ~8 KiB.
                // One connection's failure is that connection's problem: a
                // client that disconnected right after connecting can make
                // this call fail, and it must never stop the daemon.
                if let Err(error) = stream.set_nonblocking(false) {
                    eprintln!("dlgt RPC connection dropped: {error}");
                    continue;
                }
                let daemon_for_connection = Arc::clone(&daemon);
                if let Err(error) = std::thread::Builder::new()
                    .name("dlgt-rpc".to_owned())
                    .spawn(move || {
                        if let Err(error) = daemon_for_connection.handle_connection(stream) {
                            eprintln!("dlgt RPC connection failed: {error:#}");
                        }
                    })
                {
                    eprintln!("dlgt RPC connection dropped: {error}");
                }
                false
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => true,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => false,
            Err(error) => return Err(error).context("failed to accept RPC connection"),
        };
        let empty = daemon
            .sessions
            .read()
            .map_or(true, |sessions| sessions.is_empty());
        if empty {
            if empty_since.elapsed() >= EMPTY_DAEMON_IDLE_TIMEOUT {
                break;
            }
        } else {
            empty_since = Instant::now();
        }
        // Decide the idle timeout before waiting. A client that connects
        // during this sleep is accepted on the next iteration and can reset
        // the timer instead of being discarded at the timeout boundary.
        if wait_for_accept {
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    daemon.request_shutdown();
    let _ = update_thread.join();
    if let Ok(sessions) = daemon.sessions.read() {
        for runtime in sessions.values() {
            // Daemon shutdown is the ownership boundary: no provider process
            // may outlive the runtime that created it. A graceful child-only
            // stop can leave descendants alive, so terminate the whole
            // process group here.
            runtime.force_stop();
        }
    }
    // Unlink while this listener and the advisory ownership lock are still
    // held. A successor cannot acquire the lock and bind in between this
    // identity check and cleanup, and a replacement pathname is preserved.
    let socket_cleanup = remove_owned_socket(&socket_path, bound_socket_identity);
    drop(listener);
    socket_cleanup?;
    if let Some(directory) = socket_path.parent() {
        let _ = fs::remove_dir(directory);
    }
    Ok(())
}

pub(crate) struct Daemon {
    /// Daemon boot identity. Runtime state is memory-only, so no cursor may
    /// survive a restart.
    pub(crate) instance_id: String,
    /// Bounded request-id to acceptance-receipt ledger. A caller that never
    /// saw its acceptance response replays the original receipt instead of
    /// creating a duplicate Session or execution.
    receipts: ReceiptLedger,
    pub(crate) store: Arc<Mutex<Store>>,
    pub(crate) submission_changed: Arc<Condvar>,
    pub(crate) sessions: SessionMap,
    pub(crate) shutting_down: AtomicBool,
    update_notice: Arc<RwLock<Option<Value>>>,
    update_shutdown: SyncSender<()>,
    pub(crate) reaper: Arc<Reaper>,
}

pub(crate) type SessionMap = Arc<RwLock<HashMap<SessionKey, Arc<AgentRuntime>>>>;

impl Daemon {
    fn request_shutdown(&self) {
        signal_shutdown(&self.shutting_down, &self.update_shutdown);
    }

    pub(crate) fn resolve_session(&self, selector: &str) -> Result<(SessionKey, SessionRecord)> {
        let store = self.lock_store()?;
        store
            .resolve(selector)
            .and_then(|key| Some((key, store.session(key)?)))
            .with_context(|| format!("session not found: {selector}"))
            .code(Code::NotFound)
    }

    /// The current record of a Session the caller already resolved.
    pub(crate) fn session(&self, key: SessionKey) -> Result<SessionRecord> {
        self.lock_store()?
            .session(key)
            .context("session not found")
            .code(Code::NotFound)
    }

    pub(crate) fn resolve_turn(&self, id: &str) -> Result<TurnRecord> {
        self.lock_store()?
            .get_turn(id)
            .with_context(|| format!("turn not found: {id}"))
            .code(Code::NotFound)
    }

    pub(crate) fn runtime(
        &self,
        key: SessionKey,
        session: &SessionRecord,
    ) -> Result<Arc<AgentRuntime>> {
        self.sessions
            .read()
            .map_err(|_| anyhow!("session map lock poisoned"))?
            .get(&key)
            .cloned()
            .with_context(|| format!("session is not active: {}", session.id))
            .code(Code::SessionUnavailable)
    }

    pub(crate) fn runtime_is_current(
        &self,
        key: SessionKey,
        candidate: &Arc<AgentRuntime>,
    ) -> bool {
        // Release the runtime map before taking the store: the order
        // elsewhere is store, then runtime map.
        let mapped = self.sessions.read().is_ok_and(|sessions| {
            sessions
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, candidate))
        });
        mapped
            && self
                .lock_store()
                .is_ok_and(|store| store.runtime_generation_is_current(key, candidate.generation()))
    }

    pub(crate) fn lock_store(&self) -> Result<MutexGuard<'_, Store>> {
        self.store
            .lock()
            .map_err(|_| anyhow!("session store lock poisoned"))
    }
}

/// A pause at a named race window, for the integration regressions only.
/// Release builds compile it away.
pub(crate) fn test_pause(name: &str) {
    if cfg!(debug_assertions)
        && let Some(milliseconds) = std::env::var(name)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
    {
        std::thread::sleep(Duration::from_millis(milliseconds));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use super::{
        DaemonLock, is_stale_socket_error, ownership_lock_path, prepare_socket_path,
        remove_owned_socket, signal_shutdown, socket_identity, wait_for_update_check,
    };
    use crate::ops::canonical_session_id;
    use crate::protocol::{ApprovalsMode, SessionState};
    use crate::state::{NewSession, Store};

    pub(crate) fn ready_store(agent: &str) -> Store {
        let store = Store::new();
        let session_id = canonical_session_id(agent, "thread-1");
        store
            .insert_session(&NewSession {
                id: &session_id,
                alias: "@worker",
                title: "worker",
                agent,
                cwd: "/tmp",
                model: None,
                effort: None,
                harness_options: &[],
                approvals: ApprovalsMode::Auto,
            })
            .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
        let key = store.key(&session_id);
        assert!(store.set_session_running(key, Some(42)));
        assert!(store.set_session_state(key, SessionState::Idle));
        store
    }

    #[test]
    fn queued_shutdown_signal_cannot_be_lost_before_wait() {
        let shutting_down = AtomicBool::new(false);
        let (shutdown_sender, shutdown_receiver) = mpsc::sync_channel(1);
        signal_shutdown(&shutting_down, &shutdown_sender);
        assert!(shutting_down.load(Ordering::SeqCst));
        assert!(!wait_for_update_check(
            &shutdown_receiver,
            Duration::from_secs(1)
        ));
    }

    #[test]
    fn startup_leaves_an_occupied_non_socket_path_untouched() {
        let directory = tempfile::tempdir()
            .unwrap_or_else(|error| panic!("failed to create temp directory: {error}"));
        let socket_path = directory.path().join("dlgt.sock");
        fs::write(&socket_path, b"keep me")
            .unwrap_or_else(|error| panic!("failed to create occupied path: {error}"));
        let error = prepare_socket_path(&socket_path)
            .err()
            .unwrap_or_else(|| panic!("occupied non-socket path was accepted"));
        assert!(socket_path.exists());
        assert!(error.to_string().contains("non-socket"));
    }

    #[test]
    fn only_connection_refused_and_not_found_authorize_stale_socket_cleanup() {
        assert!(is_stale_socket_error(&std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused
        )));
        assert!(is_stale_socket_error(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
        assert!(!is_stale_socket_error(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!is_stale_socket_error(&std::io::Error::from(
            std::io::ErrorKind::Other
        )));
    }

    #[test]
    fn daemon_ownership_lock_serializes_starters() {
        let directory = tempfile::tempdir()
            .unwrap_or_else(|error| panic!("failed to create temp directory: {error}"));
        let socket_path = directory.path().join("dlgt.sock");
        let first = DaemonLock::acquire(&socket_path)
            .unwrap_or_else(|error| panic!("failed to acquire first lock: {error:#}"));
        assert_eq!(
            ownership_lock_path(&socket_path),
            directory.path().join("dlgt.sock.lock")
        );
        let second = DaemonLock::acquire(&socket_path)
            .err()
            .unwrap_or_else(|| panic!("second starter acquired the ownership lock"));
        assert!(second.to_string().contains("ownership lock"));
        drop(first);
        // Other tests spawn processes concurrently. A child forked before its
        // exec briefly shares every open lock file, so allow that window to
        // pass instead of treating it as a held lock.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            match DaemonLock::acquire(&socket_path) {
                Ok(_) => break,
                Err(error) if std::time::Instant::now() >= deadline => {
                    panic!("lock was not released with the daemon: {error:#}")
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
    }

    #[test]
    fn cleanup_preserves_a_replacement_path_with_a_different_identity() {
        let directory = tempfile::tempdir()
            .unwrap_or_else(|error| panic!("failed to create temp directory: {error}"));
        let socket_path = directory.path().join("dlgt.sock");
        let replacement_path = directory.path().join("replacement");
        fs::write(&socket_path, b"owned")
            .unwrap_or_else(|error| panic!("failed to create owned path: {error}"));
        let owned = socket_identity(&socket_path)
            .unwrap_or_else(|error| panic!("failed to record path identity: {error:#}"));
        fs::write(&replacement_path, b"replacement")
            .unwrap_or_else(|error| panic!("failed to create replacement: {error}"));
        fs::rename(&replacement_path, &socket_path)
            .unwrap_or_else(|error| panic!("failed to install replacement: {error}"));

        remove_owned_socket(&socket_path, owned)
            .unwrap_or_else(|error| panic!("replacement cleanup failed: {error:#}"));
        assert_eq!(
            fs::read(&socket_path)
                .unwrap_or_else(|error| panic!("replacement disappeared: {error}")),
            b"replacement"
        );
    }
}
