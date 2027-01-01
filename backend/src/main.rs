use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use axum::{
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bollard::errors::Error as DockerError;
use bollard::query_parameters::{
    ListContainersOptionsBuilder, LogsOptionsBuilder, StartContainerOptions,
    StopContainerOptionsBuilder,
};
use bollard::Docker;
use futures_util::stream::StreamExt;
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use sysinfo::{Disks, System};
use tokio::sync::Semaphore;
use tower::limit::GlobalConcurrencyLimitLayer;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::TimeoutLayer;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_CORS_ORIGINS: &str = "http://localhost:5173,http://127.0.0.1:5173";
const MAX_CONCURRENT_REQUESTS: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct AppState {
    files_root: Option<Arc<PathBuf>>,
    auth: AuthState,
}

#[derive(Clone)]
struct GuardConfig {
    allowed_origins: Arc<Vec<String>>,
    check_host: bool,
}

#[derive(Serialize)]
struct SystemInfo {
    hostname: String,
    os_name: String,
    kernel_version: String,
    architecture: String,
    uptime: u64,
}

async fn system_info() -> Json<SystemInfo> {
    Json(SystemInfo {
        hostname: sysinfo::System::host_name().unwrap_or_default(),
        os_name: sysinfo::System::name().unwrap_or_default(),
        kernel_version: sysinfo::System::kernel_version().unwrap_or_default(),
        architecture: std::env::consts::ARCH.to_string(),
        uptime: sysinfo::System::uptime(),
    })
}

#[derive(Serialize)]
struct DiskUsage {
    name: String,
    mount_point: String,
    total_space: u64,
    available_space: u64,
}

#[derive(Serialize)]
struct SystemResources {
    cpu_usage: f32,
    memory_total: u64,
    memory_used: u64,
    swap_total: u64,
    swap_used: u64,
    disks: Vec<DiskUsage>,
}

const VIRTUAL_FILESYSTEMS: &[&str] = &[
    "tmpfs",
    "devtmpfs",
    "proc",
    "sysfs",
    "overlay",
    "squashfs",
    "cgroup",
    "cgroup2",
    "debugfs",
    "tracefs",
    "pstore",
    "mqueue",
    "hugetlbfs",
    "fuse.portal",
    "autofs",
    "binfmt_misc",
    "securityfs",
    "configfs",
    "ramfs",
    "devpts",
];

async fn system_resources() -> Json<SystemResources> {
    let mut sys = System::new();
    sys.refresh_cpu_usage();
    tokio::time::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL).await;
    sys.refresh_cpu_usage();
    sys.refresh_memory();

    let mut seen = HashSet::new();
    let disks = Disks::new_with_refreshed_list()
        .list()
        .iter()
        .filter(|disk| {
            let fs = disk.file_system().to_string_lossy().to_lowercase();
            !VIRTUAL_FILESYSTEMS.contains(&fs.as_str())
        })
        .filter(|disk| seen.insert(disk.name().to_os_string()))
        .map(|disk| DiskUsage {
            name: disk.name().to_string_lossy().to_string(),
            mount_point: disk.mount_point().to_string_lossy().to_string(),
            total_space: disk.total_space(),
            available_space: disk.available_space(),
        })
        .collect();

    Json(SystemResources {
        cpu_usage: sys.global_cpu_usage(),
        memory_total: sys.total_memory(),
        memory_used: sys.used_memory(),
        swap_total: sys.total_swap(),
        swap_used: sys.used_swap(),
        disks,
    })
}

const MAX_CONTAINER_REF_LEN: usize = 128;
const MAX_LOG_BYTES: usize = 256 * 1024;
const MAX_LOG_LINE_CHARS: usize = 4096;
const MAX_LOG_LINES: usize = 1000;

#[derive(Serialize)]
struct ContainerSummary {
    id: String,
    name: String,
    image: String,
    status: String,
}

fn is_valid_container_ref(value: &str) -> bool {
    let mut chars = value.chars();
    value.len() <= MAX_CONTAINER_REF_LEN
        && chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

fn check_container_ref(id: &str) -> Result<(), (StatusCode, String)> {
    if is_valid_container_ref(id) {
        Ok(())
    } else {
        Err((StatusCode::BAD_REQUEST, "Invalid container id".to_string()))
    }
}

/// Messages from the daemon can contain container commands and environment
/// values, so only transport-level errors are logged verbatim.
fn describe_docker_error(err: &DockerError) -> String {
    match err {
        DockerError::DockerResponseServerError { status_code, .. } => {
            format!("daemon returned status {status_code}")
        }
        DockerError::IOError { .. }
        | DockerError::HttpClientError { .. }
        | DockerError::HyperResponseError { .. }
        | DockerError::RequestTimeoutError => err.to_string(),
        _ => "unexpected response from the daemon".to_string(),
    }
}

fn docker_error(err: DockerError) -> (StatusCode, String) {
    eprintln!("docker error: {}", describe_docker_error(&err));
    match err {
        DockerError::DockerResponseServerError {
            status_code: 404, ..
        } => (StatusCode::NOT_FOUND, "Container not found".to_string()),
        _ => (StatusCode::BAD_GATEWAY, "Docker request failed".to_string()),
    }
}

fn connect_docker() -> Result<Docker, (StatusCode, String)> {
    Docker::connect_with_socket_defaults().map_err(docker_error)
}

async fn docker_containers() -> Result<Json<Vec<ContainerSummary>>, (StatusCode, String)> {
    let docker = connect_docker()?;

    let options = ListContainersOptionsBuilder::default().all(true).build();

    let containers = docker
        .list_containers(Some(options))
        .await
        .map_err(docker_error)?;

    let result = containers
        .into_iter()
        .map(|c| ContainerSummary {
            id: c.id.unwrap_or_default(),
            name: c
                .names
                .and_then(|names| names.into_iter().next())
                .map(|n| n.trim_start_matches('/').to_string())
                .unwrap_or_default(),
            image: c.image.unwrap_or_default(),
            status: c.status.unwrap_or_default(),
        })
        .collect();

    Ok(Json(result))
}

fn append_log_lines(text: &str, lines: &mut Vec<String>, total_bytes: &mut usize) -> bool {
    for line in text.lines() {
        if lines.len() >= MAX_LOG_LINES {
            return false;
        }
        let line: String = line.chars().take(MAX_LOG_LINE_CHARS).collect();
        let cost = line.len() + 1;
        if *total_bytes + cost > MAX_LOG_BYTES {
            return false;
        }
        *total_bytes += cost;
        lines.push(line);
    }
    true
}

async fn container_logs(Path(id): Path<String>) -> Result<Json<Vec<String>>, (StatusCode, String)> {
    check_container_ref(&id)?;
    let docker = connect_docker()?;

    let options = LogsOptionsBuilder::default()
        .stdout(true)
        .stderr(true)
        .tail("100")
        .build();

    let mut stream = docker.logs(&id, Some(options));
    let mut lines = Vec::new();
    let mut total_bytes = 0;

    while let Some(chunk) = stream.next().await {
        let output = chunk.map_err(docker_error)?;
        if !append_log_lines(&output.to_string(), &mut lines, &mut total_bytes) {
            break;
        }
    }

    Ok(Json(lines))
}

async fn start_container(Path(id): Path<String>) -> Result<StatusCode, (StatusCode, String)> {
    check_container_ref(&id)?;
    let docker = connect_docker()?;

    docker
        .start_container(&id, None::<StartContainerOptions>)
        .await
        .map_err(docker_error)?;

    Ok(StatusCode::OK)
}

async fn stop_container(Path(id): Path<String>) -> Result<StatusCode, (StatusCode, String)> {
    check_container_ref(&id)?;
    let docker = connect_docker()?;

    let options = StopContainerOptionsBuilder::default().build();

    docker
        .stop_container(&id, Some(options))
        .await
        .map_err(docker_error)?;

    Ok(StatusCode::OK)
}

const ALLOWED_TEXT_EXTENSIONS: &[&str] = &[
    "txt", "md", "json", "yaml", "yml", "toml", "log", "conf", "env",
];
const MAX_TEXT_FILE_SIZE: u64 = 1_048_576;
const MAX_DIR_ENTRIES: usize = 5000;
const MAX_PATH_LEN: usize = 4096;

#[derive(Deserialize)]
struct PathQuery {
    path: String,
}

#[derive(Debug, Serialize)]
struct FileEntry {
    name: String,
    #[serde(rename = "type")]
    entry_type: String,
    size: Option<u64>,
    modified: u64,
}

#[derive(Serialize)]
struct FileContent {
    content: String,
}

#[derive(Debug, PartialEq)]
enum FsError {
    InvalidPath,
    NotFound,
    NotDirectory,
    NotFile,
    UnsupportedType,
    TooLarge,
    TooManyEntries,
    NotUtf8,
    Io(std::io::ErrorKind),
}

impl From<std::io::Error> for FsError {
    fn from(err: std::io::Error) -> Self {
        match err.kind() {
            std::io::ErrorKind::NotFound => FsError::NotFound,
            kind => FsError::Io(kind),
        }
    }
}

impl FsError {
    fn into_http(self) -> (StatusCode, String) {
        let (status, message) = match self {
            FsError::InvalidPath => (StatusCode::BAD_REQUEST, "Invalid path"),
            FsError::NotFound => (StatusCode::NOT_FOUND, "Not found"),
            FsError::NotDirectory => (StatusCode::BAD_REQUEST, "Path is not a directory"),
            FsError::NotFile => (StatusCode::BAD_REQUEST, "Path is not a file"),
            FsError::UnsupportedType => (StatusCode::BAD_REQUEST, "File type not supported"),
            FsError::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "File too large"),
            FsError::TooManyEntries => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "Directory has too many entries",
            ),
            FsError::NotUtf8 => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "File is not valid UTF-8 text",
            ),
            FsError::Io(std::io::ErrorKind::PermissionDenied) => {
                (StatusCode::FORBIDDEN, "Access denied")
            }
            FsError::Io(kind) => {
                eprintln!("file browser io error: {kind:?}");
                (StatusCode::INTERNAL_SERVER_ERROR, "Internal error")
            }
        };
        (status, message.to_string())
    }
}

/// Paths from clients are virtual: "/" is the configured root and a leading
/// "/" never refers to the real filesystem root.
fn resolve_in_root(root: &FsPath, requested: &str) -> Result<PathBuf, FsError> {
    if requested.len() > MAX_PATH_LEN || requested.contains('\0') {
        return Err(FsError::InvalidPath);
    }

    let relative = FsPath::new(requested.trim_start_matches('/'));
    if relative
        .components()
        .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(FsError::InvalidPath);
    }

    let canonical = root
        .join(relative)
        .canonicalize()
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::PermissionDenied => FsError::Io(err.kind()),
            _ => FsError::NotFound,
        })?;

    if canonical.starts_with(root) {
        Ok(canonical)
    } else {
        eprintln!("blocked path that resolves outside the files root");
        Err(FsError::NotFound)
    }
}

fn canonical_within(root: &FsPath, path: &FsPath) -> Option<PathBuf> {
    path.canonicalize()
        .ok()
        .filter(|canonical| canonical.starts_with(root))
}

/// resolve_in_root() and open() are separate steps, so a directory can be
/// swapped for a symlink in between. Once the file is open, the kernel knows
/// which file it really is: check that, not the path that was requested.
fn open_inside_root(root: &FsPath, path: &FsPath) -> Result<std::fs::File, FsError> {
    let file = std::fs::File::open(path)?;
    let opened =
        std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(|err| {
            eprintln!("cannot verify an opened file (is /proc mounted?)");
            FsError::Io(err.kind())
        })?;
    if opened.starts_with(root) {
        Ok(file)
    } else {
        eprintln!("blocked a path that was swapped to point outside the files root");
        Err(FsError::NotFound)
    }
}

fn is_allowed_text_file(path: &FsPath) -> bool {
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if file_name == ".env" {
        return true;
    }
    path.extension()
        .and_then(|e| e.to_str())
        .map(|ext| ALLOWED_TEXT_EXTENSIONS.contains(&ext.to_lowercase().as_str()))
        .unwrap_or(false)
}

fn list_dir(root: &FsPath, requested: &str, max_entries: usize) -> Result<Vec<FileEntry>, FsError> {
    let dir = resolve_in_root(root, requested)?;
    if !dir.is_dir() {
        return Err(FsError::NotDirectory);
    }

    // Read the directory that was verified after opening, not the path again.
    let handle = open_inside_root(root, &dir)?;
    let handle_path = PathBuf::from(format!("/proc/self/fd/{}", handle.as_raw_fd()));

    let mut result = Vec::new();
    for entry in std::fs::read_dir(&handle_path)?.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let metadata = if file_type.is_symlink() {
            let Some(target) = canonical_within(root, &entry.path()) else {
                continue;
            };
            std::fs::metadata(target)
        } else {
            entry.metadata()
        };
        let Ok(metadata) = metadata else {
            continue;
        };

        if result.len() >= max_entries {
            return Err(FsError::TooManyEntries);
        }

        let is_dir = metadata.is_dir();
        let modified = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);

        result.push(FileEntry {
            name: entry.file_name().to_string_lossy().to_string(),
            entry_type: if is_dir { "directory" } else { "file" }.to_string(),
            size: if is_dir { None } else { Some(metadata.len()) },
            modified,
        });
    }

    Ok(result)
}

fn read_text_file(root: &FsPath, requested: &str, max_size: u64) -> Result<String, FsError> {
    let path = resolve_in_root(root, requested)?;

    // Checked before open(): opening a FIFO would block forever.
    if !std::fs::metadata(&path)?.is_file() {
        return Err(FsError::NotFile);
    }
    if !is_allowed_text_file(&path) {
        return Err(FsError::UnsupportedType);
    }

    let file = open_inside_root(root, &path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(FsError::NotFile);
    }
    if metadata.len() > max_size {
        return Err(FsError::TooLarge);
    }

    // The file may grow after the size check, so the read itself is bounded.
    let mut buffer = Vec::new();
    file.take(max_size + 1).read_to_end(&mut buffer)?;
    if buffer.len() as u64 > max_size {
        return Err(FsError::TooLarge);
    }

    String::from_utf8(buffer).map_err(|_| FsError::NotUtf8)
}

fn files_root(state: &AppState) -> Result<Arc<PathBuf>, (StatusCode, String)> {
    state.files_root.clone().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "File browser is not configured".to_string(),
    ))
}

async fn run_blocking<T: Send + 'static>(
    job: impl FnOnce() -> Result<T, FsError> + Send + 'static,
) -> Result<T, (StatusCode, String)> {
    match tokio::task::spawn_blocking(job).await {
        Ok(result) => result.map_err(FsError::into_http),
        Err(_) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal error".to_string(),
        )),
    }
}

async fn list_files(
    State(state): State<AppState>,
    Query(params): Query<PathQuery>,
) -> Result<Json<Vec<FileEntry>>, (StatusCode, String)> {
    let root = files_root(&state)?;
    let entries = run_blocking(move || list_dir(&root, &params.path, MAX_DIR_ENTRIES)).await?;
    Ok(Json(entries))
}

async fn read_file_content(
    State(state): State<AppState>,
    Query(params): Query<PathQuery>,
) -> Result<Json<FileContent>, (StatusCode, String)> {
    let root = files_root(&state)?;
    let content =
        run_blocking(move || read_text_file(&root, &params.path, MAX_TEXT_FILE_SIZE)).await?;
    Ok(Json(FileContent { content }))
}

fn origin_is_allowed(origin: &HeaderValue, allowed: &[String]) -> bool {
    origin
        .to_str()
        .is_ok_and(|origin| allowed.iter().any(|a| a == origin))
}

fn host_is_loopback(host: &str) -> bool {
    let (name, port) = if let Some(rest) = host.strip_prefix('[') {
        let Some((name, tail)) = rest.split_once(']') else {
            return false;
        };
        match tail {
            "" => (name, None),
            _ => match tail.strip_prefix(':') {
                Some(port) => (name, Some(port)),
                None => return false,
            },
        }
    } else {
        match host.split_once(':') {
            Some((name, port)) => (name, Some(port)),
            None => (host, None),
        }
    };
    let port_ok =
        port.is_none_or(|p| (1..=5).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()));
    port_ok
        && matches!(
            name.to_ascii_lowercase().as_str(),
            "localhost" | "127.0.0.1" | "::1"
        )
}

/// CORS only controls which sites may read responses; it does not stop a
/// cross-site POST from being sent. Checking Origin blocks that (CSRF), and
/// checking Host blocks DNS rebinding while the API is bound to loopback.
async fn request_guard(
    State(config): State<GuardConfig>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    let origin_ok = headers
        .get(header::ORIGIN)
        .is_none_or(|origin| origin_is_allowed(origin, &config.allowed_origins));
    let host_ok = !config.check_host
        || headers
            .get(header::HOST)
            .and_then(|host| host.to_str().ok())
            .is_some_and(host_is_loopback);

    if !origin_ok || !host_ok {
        eprintln!("blocked request with a disallowed Origin or Host header");
        return (StatusCode::FORBIDDEN, "Forbidden").into_response();
    }

    next.run(request).await
}

const SESSION_COOKIE: &str = "nethrune_session";
const SESSION_TTL: Duration = Duration::from_secs(12 * 60 * 60);
const MAX_SESSIONS: usize = 32;
const MIN_PASSWORD_CHARS: usize = 12;
const MAX_PASSWORD_LEN: usize = 1024;
const MAX_LOGIN_BODY: usize = 4096;
const FREE_LOGIN_ATTEMPTS: u32 = 5;
const MAX_LOCKOUT_SECS: u64 = 900;
// Each Argon2 verification allocates ~19 MiB, so only a few may run at once.
const MAX_PARALLEL_VERIFICATIONS: usize = 2;
const PUBLIC_PATHS: &[&str] = &["/health", "/api/auth/login", "/api/auth/logout"];

struct Throttle {
    failures: u32,
    locked_until: Option<Instant>,
}

struct AuthInner {
    password_hash: String,
    cookie_secure: bool,
    sessions: Mutex<HashMap<String, Instant>>,
    throttle: Mutex<Throttle>,
    verify_slots: Arc<Semaphore>,
}

/// `inner` is `None` when no password hash is configured (authentication off).
#[derive(Clone)]
struct AuthState {
    inner: Option<Arc<AuthInner>>,
}

impl AuthState {
    fn disabled() -> Self {
        Self { inner: None }
    }

    fn enabled(password_hash: String, cookie_secure: bool) -> Self {
        Self {
            inner: Some(Arc::new(AuthInner {
                password_hash,
                cookie_secure,
                sessions: Mutex::new(HashMap::new()),
                throttle: Mutex::new(Throttle {
                    failures: 0,
                    locked_until: None,
                }),
                verify_slots: Arc::new(Semaphore::new(MAX_PARALLEL_VERIFICATIONS)),
            })),
        }
    }
}

impl AuthInner {
    fn create_session(&self) -> String {
        let token = new_session_token();
        let now = Instant::now();
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.retain(|_, expires| *expires > now);
        while sessions.len() >= MAX_SESSIONS {
            let Some(oldest) = sessions
                .iter()
                .min_by_key(|(_, expires)| **expires)
                .map(|(token, _)| token.clone())
            else {
                break;
            };
            sessions.remove(&oldest);
        }
        sessions.insert(token.clone(), now + SESSION_TTL);
        token
    }

    fn session_is_valid(&self, token: &str) -> bool {
        let now = Instant::now();
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let expires = sessions.get(token).copied();
        match expires {
            Some(expires) if expires > now => true,
            Some(_) => {
                sessions.remove(token);
                false
            }
            None => false,
        }
    }

    fn end_session(&self, token: &str) {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.remove(token);
    }

    fn lockout_remaining(&self) -> Option<Duration> {
        let throttle = self.throttle.lock().unwrap_or_else(PoisonError::into_inner);
        throttle
            .locked_until
            .and_then(|until| until.checked_duration_since(Instant::now()))
            .filter(|remaining| !remaining.is_zero())
    }

    fn record_failure(&self) {
        let mut throttle = self.throttle.lock().unwrap_or_else(PoisonError::into_inner);
        throttle.failures = throttle.failures.saturating_add(1);
        if throttle.failures >= FREE_LOGIN_ATTEMPTS {
            let exponent = (throttle.failures - FREE_LOGIN_ATTEMPTS).min(10);
            let secs = (1u64 << exponent).min(MAX_LOCKOUT_SECS);
            throttle.locked_until = Some(Instant::now() + Duration::from_secs(secs));
        }
    }

    fn reset_failures(&self) {
        let mut throttle = self.throttle.lock().unwrap_or_else(PoisonError::into_inner);
        throttle.failures = 0;
        throttle.locked_until = None;
    }
}

fn new_session_token() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    let salt = SaltString::generate(&mut OsRng);
    Ok(Argon2::default()
        .hash_password(password.as_bytes(), &salt)?
        .to_string())
}

fn verify_password(password: &str, password_hash: &str) -> bool {
    PasswordHash::new(password_hash).is_ok_and(|parsed| {
        Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok()
    })
}

fn hash_from_stdin_text(input: &str) -> Result<String, &'static str> {
    let password = input.trim_end_matches(['\n', '\r']);
    if password.chars().count() < MIN_PASSWORD_CHARS {
        return Err("the password must be at least 12 characters long");
    }
    if password.len() > MAX_PASSWORD_LEN {
        return Err("the password is too long");
    }
    hash_password(password).map_err(|_| "failed to hash the password")
}

fn run_hash_password() {
    let mut input = String::new();
    if std::io::stdin().read_line(&mut input).is_err() {
        exit_with("could not read the password from stdin");
    }
    match hash_from_stdin_text(&input) {
        Ok(hash) => println!("{hash}"),
        Err(message) => exit_with(message),
    }
}

fn session_token(headers: &HeaderMap) -> Option<&str> {
    let prefix = format!("{SESSION_COOKIE}=");
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(prefix.as_str()))
        .filter(|token| !token.is_empty())
}

fn session_cookie(token: &str, max_age_secs: u64, secure: bool) -> String {
    let secure = if secure { "; Secure" } else { "" };
    format!("{SESSION_COOKIE}={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age_secs}{secure}")
}

#[derive(Deserialize)]
struct LoginBody {
    password: String,
}

#[derive(Serialize)]
struct AuthStatus {
    authenticated: bool,
}

fn too_many_attempts(retry_after_secs: u64) -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, retry_after_secs.to_string())],
        "Too many login attempts",
    )
        .into_response()
}

async fn login(State(state): State<AppState>, Json(body): Json<LoginBody>) -> Response {
    let Some(auth) = state.auth.inner.clone() else {
        return (StatusCode::NOT_FOUND, "Authentication is not enabled").into_response();
    };
    if body.password.len() > MAX_PASSWORD_LEN {
        return (StatusCode::BAD_REQUEST, "Invalid request").into_response();
    }
    if let Some(wait) = auth.lockout_remaining() {
        return too_many_attempts(wait.as_secs() + 1);
    }
    let Ok(permit) = auth.verify_slots.clone().try_acquire_owned() else {
        return too_many_attempts(1);
    };

    let password_hash = auth.password_hash.clone();
    let password = body.password;
    let valid = tokio::task::spawn_blocking(move || verify_password(&password, &password_hash))
        .await
        .unwrap_or(false);
    drop(permit);

    if !valid {
        auth.record_failure();
        eprintln!("failed login attempt");
        return (StatusCode::UNAUTHORIZED, "Invalid credentials").into_response();
    }

    auth.reset_failures();
    let token = auth.create_session();
    let cookie = session_cookie(&token, SESSION_TTL.as_secs(), auth.cookie_secure);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, cookie)],
        Json(AuthStatus {
            authenticated: true,
        }),
    )
        .into_response()
}

async fn logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let Some(auth) = &state.auth.inner else {
        return StatusCode::NO_CONTENT.into_response();
    };
    if let Some(token) = session_token(&headers) {
        auth.end_session(token);
    }
    let cookie = session_cookie("", 0, auth.cookie_secure);
    (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response()
}

async fn auth_session() -> Json<AuthStatus> {
    Json(AuthStatus {
        authenticated: true,
    })
}

async fn require_auth(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let Some(auth) = &state.auth.inner else {
        return next.run(request).await;
    };
    if PUBLIC_PATHS.contains(&request.uri().path()) {
        return next.run(request).await;
    }
    let signed_in =
        session_token(request.headers()).is_some_and(|token| auth.session_is_valid(token));
    if signed_in {
        next.run(request).await
    } else {
        (StatusCode::UNAUTHORIZED, "Authentication required").into_response()
    }
}

fn build_app(state: AppState, guard: GuardConfig) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(
            guard
                .allowed_origins
                .iter()
                .filter_map(|origin| origin.parse::<HeaderValue>().ok()),
        ))
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE])
        .allow_credentials(true);

    let auth_state = state.clone();
    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/api/system/info", get(system_info))
        .route("/api/system/resources", get(system_resources))
        .route("/api/docker/containers", get(docker_containers))
        .route("/api/docker/containers/:id/logs", get(container_logs))
        .route("/api/docker/containers/:id/start", post(start_container))
        .route("/api/docker/containers/:id/stop", post(stop_container))
        .route("/api/files", get(list_files))
        .route("/api/files/content", get(read_file_content))
        .route(
            "/api/auth/login",
            post(login).layer(DefaultBodyLimit::max(MAX_LOGIN_BODY)),
        )
        .route("/api/auth/logout", post(logout))
        .route("/api/auth/session", get(auth_session))
        .with_state(state)
        .layer(middleware::from_fn_with_state(auth_state, require_auth))
        .layer(middleware::from_fn_with_state(guard, request_guard))
        .layer(cors);

    apply_limits(router, MAX_CONCURRENT_REQUESTS, REQUEST_TIMEOUT)
}

/// The limit is shared by all routes: axum may rebuild a plain layer for every
/// request, which would silently disable it. The timeout is the outer layer so
/// that it also covers the wait for a free slot.
fn apply_limits(router: Router, max_concurrent: usize, timeout: Duration) -> Router {
    router
        .layer(GlobalConcurrencyLimitLayer::new(max_concurrent))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            timeout,
        ))
}

fn parse_origins(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|origin| origin.trim().trim_end_matches('/').to_string())
        .filter(|origin| !origin.is_empty())
        .collect()
}

fn prepare_files_root(raw: &str) -> Result<PathBuf, &'static str> {
    let root = std::fs::canonicalize(raw)
        .ok()
        .filter(|root| root.is_dir())
        .ok_or("NETHRUNE_FILES_ROOT is not an accessible directory")?;
    if root.parent().is_none() {
        return Err("NETHRUNE_FILES_ROOT must not be the filesystem root");
    }
    Ok(root)
}

fn exit_with(message: &str) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("hash-password") {
        run_hash_password();
        return;
    }

    // Real environment variables win over .env. The error text is not printed:
    // it can contain the offending line, which may hold the password hash.
    match dotenvy::from_path(".env") {
        Ok(()) => {}
        Err(dotenvy::Error::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => eprintln!("WARNING: could not load .env (check its syntax)"),
    }

    let addr: SocketAddr = std::env::var("NETHRUNE_BIND_ADDR")
        .unwrap_or_else(|_| DEFAULT_BIND_ADDR.to_string())
        .parse()
        .unwrap_or_else(|_| exit_with("NETHRUNE_BIND_ADDR is not a valid address"));

    let allowed_origins = parse_origins(
        &std::env::var("NETHRUNE_CORS_ORIGINS")
            .unwrap_or_else(|_| DEFAULT_CORS_ORIGINS.to_string()),
    );

    let files_root = match std::env::var("NETHRUNE_FILES_ROOT") {
        Ok(raw) if !raw.trim().is_empty() => Some(Arc::new(
            prepare_files_root(&raw).unwrap_or_else(|message| exit_with(message)),
        )),
        _ => match prepare_files_root(".") {
            Ok(root) => {
                println!("file browser root: {} (current directory)", root.display());
                Some(Arc::new(root))
            }
            Err(message) => {
                eprintln!("WARNING: file browser disabled: {message}");
                None
            }
        },
    };

    let auth = match std::env::var("NETHRUNE_ADMIN_PASSWORD_HASH") {
        Ok(raw) if !raw.trim().is_empty() => {
            let password_hash = raw.trim().to_string();
            if PasswordHash::new(&password_hash).is_err() {
                exit_with(
                    "NETHRUNE_ADMIN_PASSWORD_HASH is not a valid password hash (in .env put it in single quotes)",
                );
            }
            let secure = matches!(
                std::env::var("NETHRUNE_COOKIE_SECURE").as_deref(),
                Ok("1") | Ok("true")
            );
            AuthState::enabled(password_hash, secure)
        }
        _ => AuthState::disabled(),
    };

    let loopback = addr.ip().is_loopback();
    match (auth.inner.is_some(), loopback) {
        (true, true) => println!("authentication is enabled"),
        (true, false) => eprintln!(
            "WARNING: listening on {addr}; serve it over HTTPS (reverse proxy), otherwise passwords travel in clear text"
        ),
        (false, true) => {
            eprintln!("WARNING: authentication is disabled (NETHRUNE_ADMIN_PASSWORD_HASH is not set)")
        }
        (false, false) => exit_with(
            "refusing to listen on a non-loopback address without authentication: set NETHRUNE_ADMIN_PASSWORD_HASH",
        ),
    }

    let app = build_app(
        AppState { files_root, auth },
        GuardConfig {
            allowed_origins: Arc::new(allowed_origins),
            check_host: loopback,
        },
    );

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|_| exit_with("failed to bind NETHRUNE_BIND_ADDR"));

    println!("listening on http://{addr}");
    axum::serve(listener, app).await.unwrap();
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{HeaderMap, Request};
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::OnceLock;
    use tower::ServiceExt;

    const SECRET: &str = "TOP-SECRET-OUTSIDE-ROOT";

    struct Sandbox {
        base: PathBuf,
        root: PathBuf,
        outside: PathBuf,
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.base);
        }
    }

    fn sandbox() -> Sandbox {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let base = std::env::temp_dir().join(format!(
            "nethrune-test-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(base.join("root/sub")).unwrap();
        std::fs::create_dir_all(base.join("outside")).unwrap();
        let base = base.canonicalize().unwrap();

        std::fs::write(base.join("root/notes.txt"), "hello").unwrap();
        std::fs::write(base.join("root/sub/inner.md"), "inner").unwrap();
        std::fs::write(base.join("outside/secret.txt"), SECRET).unwrap();

        Sandbox {
            root: base.join("root"),
            outside: base.join("outside"),
            base,
        }
    }

    fn read(sb: &Sandbox, path: &str) -> Result<String, FsError> {
        read_text_file(&sb.root, path, MAX_TEXT_FILE_SIZE)
    }

    fn list(sb: &Sandbox, path: &str) -> Result<Vec<FileEntry>, FsError> {
        list_dir(&sb.root, path, MAX_DIR_ENTRIES)
    }

    fn names(entries: Vec<FileEntry>) -> Vec<String> {
        let mut names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        names.sort();
        names
    }

    #[test]
    fn lists_root_and_subdirectory() {
        let sb = sandbox();
        assert_eq!(names(list(&sb, "/").unwrap()), ["notes.txt", "sub"]);
        assert_eq!(names(list(&sb, "").unwrap()), ["notes.txt", "sub"]);
        assert_eq!(names(list(&sb, "/sub").unwrap()), ["inner.md"]);
    }

    #[test]
    fn rejects_parent_directory_components() {
        let sb = sandbox();
        for path in [
            "..",
            "/..",
            "/../outside",
            "/sub/../../outside/secret.txt",
            "sub/..",
            "/./../",
        ] {
            assert_eq!(list(&sb, path).unwrap_err(), FsError::InvalidPath, "{path}");
            assert_eq!(read(&sb, path).unwrap_err(), FsError::InvalidPath, "{path}");
        }
    }

    #[test]
    fn rejects_nul_bytes_and_very_long_paths() {
        let sb = sandbox();
        assert_eq!(read(&sb, "/a\0b.txt").unwrap_err(), FsError::InvalidPath);
        let long = format!("/{}", "a".repeat(MAX_PATH_LEN + 1));
        assert_eq!(list(&sb, &long).unwrap_err(), FsError::InvalidPath);
    }

    #[test]
    fn absolute_paths_never_reach_the_real_filesystem() {
        let sb = sandbox();
        let secret = sb.outside.join("secret.txt");
        assert_eq!(
            read(&sb, secret.to_str().unwrap()).unwrap_err(),
            FsError::NotFound
        );
        assert_eq!(
            list(&sb, sb.outside.to_str().unwrap()).unwrap_err(),
            FsError::NotFound
        );
        assert_eq!(read(&sb, "/etc/hostname").unwrap_err(), FsError::NotFound);
    }

    #[test]
    fn symlink_to_outside_directory_is_blocked() {
        let sb = sandbox();
        symlink(&sb.outside, sb.root.join("escape")).unwrap();
        assert_eq!(list(&sb, "/escape").unwrap_err(), FsError::NotFound);
        assert_eq!(
            read(&sb, "/escape/secret.txt").unwrap_err(),
            FsError::NotFound
        );
    }

    #[test]
    fn symlink_to_outside_file_is_blocked() {
        let sb = sandbox();
        symlink(sb.outside.join("secret.txt"), sb.root.join("leak.txt")).unwrap();
        assert_eq!(read(&sb, "/leak.txt").unwrap_err(), FsError::NotFound);
    }

    #[test]
    fn symlink_to_sibling_with_same_name_prefix_is_blocked() {
        let sb = sandbox();
        let evil = sb.base.join("root-evil");
        std::fs::create_dir_all(&evil).unwrap();
        std::fs::write(evil.join("secret.txt"), SECRET).unwrap();
        symlink(&evil, sb.root.join("evil")).unwrap();
        assert_eq!(
            read(&sb, "/evil/secret.txt").unwrap_err(),
            FsError::NotFound
        );
    }

    #[test]
    fn symlink_loops_are_not_found() {
        let sb = sandbox();
        symlink(sb.root.join("b.txt"), sb.root.join("a.txt")).unwrap();
        symlink(sb.root.join("a.txt"), sb.root.join("b.txt")).unwrap();
        assert_eq!(read(&sb, "/a.txt").unwrap_err(), FsError::NotFound);
        assert!(!names(list(&sb, "/").unwrap()).contains(&"a.txt".to_string()));
    }

    #[test]
    fn symlinks_inside_root_keep_working() {
        let sb = sandbox();
        symlink(sb.root.join("notes.txt"), sb.root.join("alias.txt")).unwrap();
        symlink(sb.root.join("sub"), sb.root.join("subdir-link")).unwrap();
        assert_eq!(read(&sb, "/alias.txt").unwrap(), "hello");
        assert_eq!(read(&sb, "/subdir-link/inner.md").unwrap(), "inner");

        let entries = list(&sb, "/").unwrap();
        let link = entries.iter().find(|e| e.name == "subdir-link").unwrap();
        assert_eq!(link.entry_type, "directory");
    }

    #[test]
    fn listing_hides_symlinks_that_leave_the_root() {
        let sb = sandbox();
        symlink(&sb.outside, sb.root.join("escape")).unwrap();
        symlink(sb.outside.join("secret.txt"), sb.root.join("leak.txt")).unwrap();
        assert_eq!(names(list(&sb, "/").unwrap()), ["notes.txt", "sub"]);
    }

    #[test]
    fn reads_allowed_text_files() {
        let sb = sandbox();
        std::fs::write(sb.root.join(".env"), "KEY=value").unwrap();
        std::fs::write(sb.root.join("Config.JSON"), "{}").unwrap();
        assert_eq!(read(&sb, "/notes.txt").unwrap(), "hello");
        assert_eq!(read(&sb, "/sub/inner.md").unwrap(), "inner");
        assert_eq!(read(&sb, "/.env").unwrap(), "KEY=value");
        assert_eq!(read(&sb, "/Config.JSON").unwrap(), "{}");
    }

    #[test]
    fn rejects_unsupported_file_types() {
        let sb = sandbox();
        for name in [
            "key.pem",
            "image.png",
            "noext",
            "run.txt.exe",
            ".bashrc",
            ".env.local",
        ] {
            std::fs::write(sb.root.join(name), "x").unwrap();
            assert_eq!(
                read(&sb, &format!("/{name}")).unwrap_err(),
                FsError::UnsupportedType,
                "{name}"
            );
        }
    }

    #[test]
    fn rejects_directories_and_missing_files() {
        let sb = sandbox();
        assert_eq!(read(&sb, "/sub").unwrap_err(), FsError::NotFile);
        assert_eq!(read(&sb, "/missing.txt").unwrap_err(), FsError::NotFound);
        assert_eq!(list(&sb, "/notes.txt").unwrap_err(), FsError::NotDirectory);
    }

    #[test]
    fn enforces_file_size_limit() {
        let sb = sandbox();
        std::fs::write(sb.root.join("ten.txt"), "0123456789").unwrap();
        assert_eq!(read_text_file(&sb.root, "/ten.txt", 10).unwrap().len(), 10);
        assert_eq!(
            read_text_file(&sb.root, "/ten.txt", 9).unwrap_err(),
            FsError::TooLarge
        );
    }

    #[test]
    fn rejects_non_utf8_content() {
        let sb = sandbox();
        std::fs::write(sb.root.join("binary.txt"), [0xff, 0xfe, 0xfd]).unwrap();
        assert_eq!(read(&sb, "/binary.txt").unwrap_err(), FsError::NotUtf8);
    }

    #[test]
    fn fifo_is_rejected_without_blocking() {
        let sb = sandbox();
        let fifo = sb.root.join("pipe.log");
        let created = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .is_ok_and(|status| status.success());
        if created {
            assert_eq!(read(&sb, "/pipe.log").unwrap_err(), FsError::NotFile);
        }
    }

    #[test]
    fn enforces_directory_entry_limit() {
        let sb = sandbox();
        std::fs::create_dir(sb.root.join("many")).unwrap();
        for i in 0..5 {
            std::fs::write(sb.root.join(format!("many/{i}.txt")), "x").unwrap();
        }
        assert_eq!(list_dir(&sb.root, "/many", 5).unwrap().len(), 5);
        assert_eq!(
            list_dir(&sb.root, "/many", 4).unwrap_err(),
            FsError::TooManyEntries
        );
    }

    #[test]
    fn files_root_must_be_a_real_non_root_directory() {
        let sb = sandbox();
        assert!(prepare_files_root("/").is_err());
        assert!(prepare_files_root("/definitely/missing/dir").is_err());
        assert!(prepare_files_root(sb.root.join("notes.txt").to_str().unwrap()).is_err());
        assert_eq!(
            prepare_files_root(sb.root.to_str().unwrap()).unwrap(),
            sb.root
        );
    }

    #[test]
    fn validates_container_references() {
        for valid in ["abc", "test-nginx", "my_app.1", &"a".repeat(64), "A1"] {
            assert!(is_valid_container_ref(valid), "{valid}");
        }
        for invalid in [
            "",
            "..",
            "../images/json",
            "a/b",
            "a b",
            "a?all=1",
            "a#b",
            "-leading",
            ".hidden",
            "ключ",
            &"a".repeat(MAX_CONTAINER_REF_LEN + 1),
        ] {
            assert!(!is_valid_container_ref(invalid), "{invalid}");
        }
    }

    #[test]
    fn log_output_is_capped() {
        let mut lines = Vec::new();
        let mut total = 0;
        let long_line = "a".repeat(MAX_LOG_LINE_CHARS + 100);
        assert!(append_log_lines(&long_line, &mut lines, &mut total));
        assert_eq!(lines[0].len(), MAX_LOG_LINE_CHARS);

        let big = format!("{}\n", "b".repeat(4000)).repeat(200);
        assert!(!append_log_lines(&big, &mut lines, &mut total));
        assert!(total <= MAX_LOG_BYTES);
    }

    #[test]
    fn recognises_loopback_hosts_only() {
        for host in [
            "localhost",
            "localhost:8080",
            "LOCALHOST:1",
            "127.0.0.1:8080",
            "[::1]:8080",
            "[::1]",
            "localhost:65535",
        ] {
            assert!(host_is_loopback(host), "{host}");
        }
        for host in [
            "",
            "evil.example",
            "localhost.evil.example",
            "127.0.0.1.evil.example:8080",
            "0.0.0.0:8080",
            "192.168.1.5:8080",
            "[::2]:80",
            "localhost:evil.example",
            "localhost:80:90",
            "localhost: 8080",
            "localhost:8080x",
            "localhost:123456",
            "localhost:",
            "[::1]x",
            "[::1",
            "[::1]:",
            "[::1]:abc",
            "::1",
        ] {
            assert!(!host_is_loopback(host), "{host}");
        }
    }

    #[test]
    fn parses_origin_list() {
        assert_eq!(
            parse_origins("http://a.test/, http://b.test ,,"),
            ["http://a.test", "http://b.test"]
        );
    }

    fn app(root: Option<&FsPath>) -> Router {
        build_app(
            AppState {
                files_root: root.map(|r| Arc::new(r.to_path_buf())),
                auth: AuthState::disabled(),
            },
            GuardConfig {
                allowed_origins: Arc::new(parse_origins(DEFAULT_CORS_ORIGINS)),
                check_host: true,
            },
        )
    }

    async fn send_body(
        app: &Router,
        method: Method,
        uri: &str,
        extra_headers: &[(&str, &str)],
        payload: &str,
    ) -> (StatusCode, HeaderMap, String) {
        let mut builder = Request::builder().method(method).uri(uri);
        if !extra_headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("host"))
        {
            builder = builder.header(header::HOST, "localhost:8080");
        }
        for (key, value) in extra_headers {
            builder = builder.header(*key, *value);
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::from(payload.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), 4_000_000)
            .await
            .unwrap();
        (status, headers, String::from_utf8_lossy(&body).to_string())
    }

    async fn send(
        app: &Router,
        method: Method,
        uri: &str,
        extra_headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, String) {
        send_body(app, method, uri, extra_headers, "").await
    }

    #[tokio::test]
    async fn foreign_origins_are_rejected_including_cross_site_posts() {
        let app = app(None);
        let evil = [("origin", "http://evil.example")];
        assert_eq!(
            send(&app, Method::GET, "/health", &evil).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(&app, Method::POST, "/api/docker/containers/abc/stop", &evil)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn allowed_origin_gets_a_specific_cors_header() {
        let app = app(None);
        let (status, headers, _) = send(
            &app,
            Method::GET,
            "/health",
            &[("origin", "http://localhost:5173")],
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get("access-control-allow-origin").unwrap(),
            "http://localhost:5173"
        );
    }

    #[tokio::test]
    async fn unknown_host_header_is_rejected_on_loopback() {
        let app = app(None);
        let evil = send(&app, Method::GET, "/health", &[("host", "evil.example")]).await;
        assert_eq!(evil.0, StatusCode::FORBIDDEN);
        for host in ["localhost:8080", "127.0.0.1:8080", "[::1]:8080"] {
            let ok = send(&app, Method::GET, "/health", &[("host", host)]).await;
            assert_eq!(ok.0, StatusCode::OK, "{host}");
        }
    }

    #[tokio::test]
    async fn file_endpoints_are_disabled_without_a_root() {
        let app = app(None);
        let (status, _, _) = send(&app, Method::GET, "/api/files?path=/", &[]).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, _) = send(&app, Method::GET, "/api/files/content?path=/a.txt", &[]).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn file_endpoints_serve_the_root_without_leaking_real_paths() {
        let sb = sandbox();
        let app = app(Some(&sb.root));

        let (status, _, body) = send(&app, Method::GET, "/api/files?path=/", &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("notes.txt"));
        assert!(!body.contains(sb.base.to_str().unwrap()));

        let (status, _, body) =
            send(&app, Method::GET, "/api/files/content?path=/notes.txt", &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("hello"));

        let (status, _, body) =
            send(&app, Method::GET, "/api/files/content?path=/nope.txt", &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, "Not found");
    }

    #[tokio::test]
    async fn traversal_attempts_over_http_never_return_outside_data() {
        let sb = sandbox();
        symlink(&sb.outside, sb.root.join("escape")).unwrap();
        let app = app(Some(&sb.root));
        let absolute = format!("{}/secret.txt", sb.outside.display());

        let attempts = [
            "/api/files/content?path=/../outside/secret.txt".to_string(),
            "/api/files/content?path=%2e%2e/outside/secret.txt".to_string(),
            "/api/files/content?path=/sub/%2e%2e/%2e%2e/outside/secret.txt".to_string(),
            "/api/files/content?path=/escape/secret.txt".to_string(),
            format!("/api/files/content?path={absolute}"),
            "/api/files?path=/escape".to_string(),
            format!("/api/files?path={}", sb.outside.display()),
        ];
        for uri in attempts {
            let (status, _, body) = send(&app, Method::GET, &uri, &[]).await;
            assert!(status.is_client_error(), "{uri} -> {status}");
            assert!(!body.contains(SECRET), "{uri}");
            assert!(!body.contains("secret.txt"), "{uri}");
        }
    }

    #[tokio::test]
    async fn malformed_container_ids_are_rejected_before_docker_is_contacted() {
        let app = app(None);
        for uri in [
            "/api/docker/containers/..%2Fimages%2Fjson/logs",
            "/api/docker/containers/a%20b/logs",
            "/api/docker/containers/x%3Fall%3D1/logs",
        ] {
            let (status, _, body) = send(&app, Method::GET, uri, &[]).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
            assert_eq!(body, "Invalid container id");
        }
        for action in ["start", "stop"] {
            let uri = format!("/api/docker/containers/..%2Fcontainers%2Fprune/{action}");
            let (status, _, _) = send(&app, Method::POST, &uri, &[]).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        }
    }

    #[test]
    fn docker_errors_never_expose_daemon_messages() {
        let secret = || DockerError::DockerResponseServerError {
            status_code: 500,
            message: "token=XYZ /var/lib/docker/overlay2/abc".to_string(),
        };
        let logged = describe_docker_error(&secret());
        assert!(logged.contains("500"));
        assert!(!logged.contains("XYZ") && !logged.contains("/var/lib"));

        let (status, body) = docker_error(secret());
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(body, "Docker request failed");

        let (status, body) = docker_error(DockerError::DockerResponseServerError {
            status_code: 404,
            message: "No such container: private-name".to_string(),
        });
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, "Container not found");
    }

    #[test]
    fn log_line_count_is_capped_even_for_empty_lines() {
        let mut lines = Vec::new();
        let mut total = 0;
        assert!(!append_log_lines(
            &"\n".repeat(1_000_000),
            &mut lines,
            &mut total
        ));
        assert_eq!(lines.len(), MAX_LOG_LINES);
        assert!(total <= MAX_LOG_BYTES);
    }

    fn swap_directory_for_symlink(sb: &Sandbox, name: &str) {
        std::fs::rename(sb.root.join(name), sb.root.join(format!("{name}.bak"))).unwrap();
        symlink(&sb.outside, sb.root.join(name)).unwrap();
    }

    #[test]
    fn file_swapped_between_resolving_and_opening_is_caught() {
        let sb = sandbox();
        std::fs::create_dir(sb.root.join("real")).unwrap();
        std::fs::write(sb.root.join("real/secret.txt"), "INSIDE").unwrap();

        let resolved = resolve_in_root(&sb.root, "/real/secret.txt").unwrap();
        swap_directory_for_symlink(&sb, "real");

        // A plain open() of the already approved path now reads the outside file.
        assert_eq!(std::fs::read_to_string(&resolved).unwrap(), SECRET);
        assert_eq!(
            open_inside_root(&sb.root, &resolved).unwrap_err(),
            FsError::NotFound
        );
    }

    #[test]
    fn directory_swapped_between_resolving_and_opening_is_caught() {
        let sb = sandbox();
        std::fs::create_dir(sb.root.join("real")).unwrap();

        let resolved = resolve_in_root(&sb.root, "/real").unwrap();
        swap_directory_for_symlink(&sb, "real");

        assert_eq!(
            open_inside_root(&sb.root, &resolved).unwrap_err(),
            FsError::NotFound
        );
    }

    #[test]
    #[ignore = "timing based: cargo test -- --ignored"]
    fn swapping_directories_while_reading_never_leaks() {
        use std::sync::atomic::AtomicBool;

        let sb = sandbox();
        std::fs::create_dir(sb.root.join("real")).unwrap();
        std::fs::write(sb.root.join("real/secret.txt"), "INSIDE").unwrap();
        std::fs::write(sb.outside.join("leak-marker.txt"), "x").unwrap();

        let stop = AtomicBool::new(false);
        let (mut attempts, mut leaks) = (0u64, 0u64);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let real = sb.root.join("real");
                let backup = sb.root.join("real.bak");
                while !stop.load(Ordering::Relaxed) {
                    let _ = std::fs::rename(&real, &backup);
                    let _ = symlink(&sb.outside, &real);
                    std::thread::yield_now();
                    let _ = std::fs::remove_file(&real);
                    let _ = std::fs::rename(&backup, &real);
                    std::thread::yield_now();
                }
            });

            let started = std::time::Instant::now();
            while started.elapsed() < Duration::from_secs(8) {
                attempts += 1;
                if read(&sb, "/real/secret.txt").is_ok_and(|content| content == SECRET) {
                    leaks += 1;
                }
                if list(&sb, "/real")
                    .is_ok_and(|e| e.iter().any(|entry| entry.name == "leak-marker.txt"))
                {
                    leaks += 1;
                }
            }
            stop.store(true, Ordering::Relaxed);
        });
        println!("attempts={attempts} leaks={leaks}");
        assert_eq!(leaks, 0);
    }

    async fn timed_burst(app: &Router, uris: Vec<&'static str>) -> (Vec<StatusCode>, Duration) {
        let started = std::time::Instant::now();
        let statuses = futures_util::future::join_all(uris.into_iter().map(|uri| {
            let app = app.clone();
            async move {
                let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
                app.oneshot(request).await.unwrap().status()
            }
        }))
        .await;
        (statuses, started.elapsed())
    }

    fn slow_router(sleep: Duration) -> Router {
        let handler = move || async move {
            tokio::time::sleep(sleep).await;
            "done"
        };
        Router::new()
            .route("/a", get(handler))
            .route("/b", get(handler))
    }

    #[tokio::test]
    async fn concurrency_limit_is_enforced_and_shared_by_all_routes() {
        let app = apply_limits(
            slow_router(Duration::from_millis(300)),
            2,
            Duration::from_secs(10),
        );
        let (statuses, elapsed) = timed_burst(&app, vec!["/a", "/a", "/b", "/b"]).await;
        assert!(statuses.iter().all(|s| *s == StatusCode::OK));
        assert!(
            elapsed >= Duration::from_millis(550),
            "routes did not share the limit: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn timeout_also_covers_waiting_for_a_free_slot() {
        let app = apply_limits(
            slow_router(Duration::from_secs(3)),
            2,
            Duration::from_millis(400),
        );
        let (statuses, elapsed) = timed_burst(&app, vec!["/a"; 6]).await;
        assert!(statuses.iter().all(|s| *s == StatusCode::REQUEST_TIMEOUT));
        assert!(
            elapsed < Duration::from_millis(900),
            "queued requests outlived the timeout: {elapsed:?}"
        );
    }

    const TEST_PASSWORD: &str = "correct horse battery staple";
    const JSON_HEADER: (&str, &str) = ("content-type", "application/json");
    const LOGIN_URI: &str = "/api/auth/login";

    fn test_password_hash() -> String {
        static HASH: OnceLock<String> = OnceLock::new();
        HASH.get_or_init(|| hash_password(TEST_PASSWORD).unwrap())
            .clone()
    }

    fn auth_app(cookie_secure: bool) -> (Router, Arc<AuthInner>) {
        let auth = AuthState::enabled(test_password_hash(), cookie_secure);
        let inner = auth.inner.clone().unwrap();
        let router = build_app(
            AppState {
                files_root: None,
                auth,
            },
            GuardConfig {
                allowed_origins: Arc::new(parse_origins(DEFAULT_CORS_ORIGINS)),
                check_host: true,
            },
        );
        (router, inner)
    }

    async fn login_as(app: &Router, password: &str) -> (StatusCode, HeaderMap, String) {
        let body = format!(r#"{{"password":"{password}"}}"#);
        send_body(app, Method::POST, LOGIN_URI, &[JSON_HEADER], &body).await
    }

    fn cookie_pair(headers: &HeaderMap) -> String {
        let set_cookie = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        set_cookie.split(';').next().unwrap().to_string()
    }

    #[test]
    fn passwords_are_hashed_with_argon2id_and_verified() {
        let hash = test_password_hash();
        assert!(hash.starts_with("$argon2id$"));
        assert!(!hash.contains(TEST_PASSWORD));
        assert!(verify_password(TEST_PASSWORD, &hash));
        assert!(!verify_password("wrong password!", &hash));
        assert!(!verify_password("", &hash));
        assert!(!verify_password(TEST_PASSWORD, "not a hash"));
        assert!(!verify_password(TEST_PASSWORD, ""));
        assert_ne!(hash, hash_password(TEST_PASSWORD).unwrap());
    }

    #[test]
    fn hash_password_command_enforces_password_rules() {
        assert!(hash_from_stdin_text("short\n").is_err());
        assert!(hash_from_stdin_text("\n").is_err());
        assert!(hash_from_stdin_text(&"a".repeat(MAX_PASSWORD_LEN + 1)).is_err());
        let hash = hash_from_stdin_text(&format!("{TEST_PASSWORD}\r\n")).unwrap();
        assert!(verify_password(TEST_PASSWORD, &hash));
    }

    #[test]
    fn session_token_is_read_only_from_the_exact_cookie_name() {
        let headers = |value: &str| {
            let mut map = HeaderMap::new();
            map.append(header::COOKIE, HeaderValue::from_str(value).unwrap());
            map
        };
        assert_eq!(session_token(&headers("nethrune_session=abc")), Some("abc"));
        assert_eq!(
            session_token(&headers("a=1; nethrune_session=abc; b=2")),
            Some("abc")
        );
        assert_eq!(session_token(&headers("xnethrune_session=abc")), None);
        assert_eq!(session_token(&headers("nethrune_session=")), None);
        assert_eq!(session_token(&headers("other=1")), None);
        assert_eq!(session_token(&HeaderMap::new()), None);
    }

    #[test]
    fn sessions_are_unique_expire_end_and_are_capped() {
        let auth = AuthState::enabled("unused".into(), false).inner.unwrap();
        let tokens: HashSet<String> = (0..50).map(|_| auth.create_session()).collect();
        assert_eq!(tokens.len(), 50);
        assert!(tokens.iter().all(|t| t.len() == 64));

        let token = auth.create_session();
        assert!(auth.session_is_valid(&token));
        assert!(!auth.session_is_valid(&"0".repeat(64)));
        auth.end_session(&token);
        assert!(!auth.session_is_valid(&token));

        let expired = auth.create_session();
        let past = Instant::now() - Duration::from_secs(1);
        auth.sessions.lock().unwrap().insert(expired.clone(), past);
        assert!(!auth.session_is_valid(&expired));
        assert!(!auth.sessions.lock().unwrap().contains_key(&expired));

        let first = auth.create_session();
        let newest: Vec<String> = (0..MAX_SESSIONS + 5)
            .map(|_| auth.create_session())
            .collect();
        assert!(auth.sessions.lock().unwrap().len() <= MAX_SESSIONS);
        assert!(!auth.session_is_valid(&first));
        assert!(auth.session_is_valid(newest.last().unwrap()));
    }

    #[test]
    fn repeated_failures_lock_logins_with_growing_delays() {
        let auth = AuthState::enabled("unused".into(), false).inner.unwrap();
        for _ in 0..FREE_LOGIN_ATTEMPTS - 1 {
            auth.record_failure();
        }
        assert!(auth.lockout_remaining().is_none());

        auth.record_failure();
        assert!(auth.lockout_remaining().unwrap() <= Duration::from_secs(1));

        for _ in 0..30 {
            auth.record_failure();
        }
        let capped = auth.lockout_remaining().unwrap();
        assert!(capped > Duration::from_secs(600));
        assert!(capped <= Duration::from_secs(MAX_LOCKOUT_SECS));

        auth.reset_failures();
        assert!(auth.lockout_remaining().is_none());
    }

    #[tokio::test]
    async fn protected_routes_need_a_session_but_health_and_login_do_not() {
        let (app, _) = auth_app(false);
        assert_eq!(
            send(&app, Method::GET, "/health", &[]).await.0,
            StatusCode::OK
        );

        for uri in [
            "/api/system/info",
            "/api/system/resources",
            "/api/files?path=/",
            "/api/files/content?path=/a.txt",
            "/api/docker/containers",
            "/api/docker/containers/web/logs",
            "/api/auth/session",
            "/nothing/here",
        ] {
            let (status, headers, body) = send(&app, Method::GET, uri, &[]).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
            assert_eq!(body, "Authentication required");
            assert!(headers.get(header::SET_COOKIE).is_none());
        }
        for action in ["start", "stop"] {
            let uri = format!("/api/docker/containers/web/{action}");
            let (status, _, _) = send(&app, Method::POST, &uri, &[]).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        }
    }

    #[tokio::test]
    async fn wrong_passwords_are_rejected_without_a_cookie() {
        let (app, _) = auth_app(false);
        let (status, headers, body) = login_as(&app, "not the password").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, "Invalid credentials");
        assert!(headers.get(header::SET_COOKIE).is_none());
    }

    #[tokio::test]
    async fn login_sets_a_strict_http_only_cookie_that_unlocks_the_api() {
        let (app, _) = auth_app(false);
        let (status, headers, body) = login_as(&app, TEST_PASSWORD).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, r#"{"authenticated":true}"#);

        let set_cookie = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        for part in ["HttpOnly", "SameSite=Strict", "Path=/", "Max-Age=43200"] {
            assert!(set_cookie.contains(part), "{set_cookie}");
        }
        assert!(!set_cookie.contains("Secure"));

        let pair = cookie_pair(&headers);
        let token = pair.strip_prefix("nethrune_session=").unwrap();
        assert_eq!(token.len(), 64);
        assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!body.contains(token));

        let with_cookie = [("cookie", pair.as_str())];
        let session = send(&app, Method::GET, "/api/auth/session", &with_cookie).await;
        assert_eq!(session.0, StatusCode::OK);
        let info = send(&app, Method::GET, "/api/system/info", &with_cookie).await;
        assert_eq!(info.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn secure_flag_is_added_when_configured() {
        let (app, _) = auth_app(true);
        let (_, headers, _) = login_as(&app, TEST_PASSWORD).await;
        let set_cookie = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        assert!(set_cookie.ends_with("; Secure"), "{set_cookie}");
    }

    #[tokio::test]
    async fn unknown_and_tampered_tokens_are_rejected() {
        let (app, _) = auth_app(false);
        let (_, headers, _) = login_as(&app, TEST_PASSWORD).await;
        let tampered = format!("{}0", cookie_pair(&headers));
        let forged = format!("nethrune_session={}", "a".repeat(64));
        for cookie in [
            tampered.as_str(),
            forged.as_str(),
            "nethrune_session=",
            "other=1",
        ] {
            let (status, _, _) = send(
                &app,
                Method::GET,
                "/api/auth/session",
                &[("cookie", cookie)],
            )
            .await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{cookie}");
        }
    }

    #[tokio::test]
    async fn logout_ends_the_session_and_clears_the_cookie() {
        let (app, _) = auth_app(false);
        let (_, headers, _) = login_as(&app, TEST_PASSWORD).await;
        let pair = cookie_pair(&headers);
        let cookie = [("cookie", pair.as_str())];

        let (status, headers, _) = send(&app, Method::POST, "/api/auth/logout", &cookie).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let cleared = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        assert!(cleared.contains("Max-Age=0"), "{cleared}");

        let (status, _, _) = send(&app, Method::GET, "/api/auth/session", &cookie).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, _, _) = send(&app, Method::POST, "/api/auth/logout", &[]).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn repeated_failures_lock_login_even_for_the_right_password() {
        let (app, _) = auth_app(false);
        for _ in 0..FREE_LOGIN_ATTEMPTS {
            assert_eq!(
                login_as(&app, "wrong password").await.0,
                StatusCode::UNAUTHORIZED
            );
        }
        let (status, headers, _) = login_as(&app, TEST_PASSWORD).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        let retry: u64 = headers
            .get(header::RETRY_AFTER)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(retry >= 1);
        assert!(headers.get(header::SET_COOKIE).is_none());
    }

    #[tokio::test]
    async fn a_successful_login_resets_the_failure_counter() {
        let (app, _) = auth_app(false);
        for _ in 0..FREE_LOGIN_ATTEMPTS - 1 {
            login_as(&app, "wrong password").await;
        }
        assert_eq!(login_as(&app, TEST_PASSWORD).await.0, StatusCode::OK);
        for _ in 0..FREE_LOGIN_ATTEMPTS - 1 {
            assert_eq!(
                login_as(&app, "wrong password").await.0,
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(login_as(&app, TEST_PASSWORD).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn login_validates_the_request_body() {
        let (app, _) = auth_app(false);
        let post = |headers: &'static [(&'static str, &'static str)], body: String| {
            let app = app.clone();
            async move {
                send_body(&app, Method::POST, LOGIN_URI, headers, &body)
                    .await
                    .0
            }
        };

        let big = format!(r#"{{"password":"{}"}}"#, "a".repeat(10_000));
        assert_eq!(
            post(&[JSON_HEADER], big).await,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            login_as(&app, &"a".repeat(MAX_PASSWORD_LEN + 1)).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            post(&[("content-type", "text/plain")], "x".into()).await,
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        );
        assert_eq!(
            post(&[JSON_HEADER], "{}".into()).await,
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            post(&[JSON_HEADER], "not json".into()).await,
            StatusCode::BAD_REQUEST
        );

        // None of those counted as failed logins.
        assert_eq!(login_as(&app, TEST_PASSWORD).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn login_is_refused_while_all_verification_slots_are_busy() {
        let (app, inner) = auth_app(false);
        let held = inner
            .verify_slots
            .clone()
            .try_acquire_many_owned(MAX_PARALLEL_VERIFICATIONS as u32)
            .unwrap();
        let (status, headers, _) = login_as(&app, TEST_PASSWORD).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.get(header::RETRY_AFTER).is_some());

        drop(held);
        assert_eq!(login_as(&app, TEST_PASSWORD).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn login_from_a_foreign_origin_is_rejected_before_the_password_is_checked() {
        let (app, _) = auth_app(false);
        let body = format!(r#"{{"password":"{TEST_PASSWORD}"}}"#);
        let headers = [JSON_HEADER, ("origin", "http://evil.example")];
        let (status, response_headers, _) =
            send_body(&app, Method::POST, LOGIN_URI, &headers, &body).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(response_headers.get(header::SET_COOKIE).is_none());
    }

    #[tokio::test]
    async fn cors_allows_credentials_for_the_dashboard_origin() {
        let (app, _) = auth_app(false);
        let origin = [("origin", "http://localhost:5173")];
        let (_, headers, _) = send(&app, Method::GET, "/health", &origin).await;
        assert_eq!(
            headers.get("access-control-allow-credentials").unwrap(),
            "true"
        );
        assert_eq!(
            headers.get("access-control-allow-origin").unwrap(),
            "http://localhost:5173"
        );
    }

    #[tokio::test]
    async fn without_a_configured_hash_nothing_changes() {
        let app = app(None);
        assert_eq!(
            send(&app, Method::GET, "/api/system/info", &[]).await.0,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, Method::GET, "/api/auth/session", &[]).await.0,
            StatusCode::OK
        );
        assert_eq!(login_as(&app, TEST_PASSWORD).await.0, StatusCode::NOT_FOUND);
        let (status, headers, _) = send(&app, Method::POST, "/api/auth/logout", &[]).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(headers.get(header::SET_COOKIE).is_none());
    }
}