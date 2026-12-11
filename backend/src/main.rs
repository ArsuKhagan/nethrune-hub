use axum::{
    extract::{Path, Query, Request, State},
    http::{header, HeaderValue, Method, StatusCode},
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
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::Read;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::{Component, Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use sysinfo::{Disks, System};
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

fn build_app(state: AppState, guard: GuardConfig) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(
            guard
                .allowed_origins
                .iter()
                .filter_map(|origin| origin.parse::<HeaderValue>().ok()),
        ))
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE]);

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
        .with_state(state)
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
        _ => {
            eprintln!("NETHRUNE_FILES_ROOT is not set: the file browser is disabled");
            None
        }
    };

    let loopback = addr.ip().is_loopback();
    if !loopback {
        eprintln!("WARNING: listening on {addr}; the API has no authentication");
    }

    let app = build_app(
        AppState { files_root },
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
            },
            GuardConfig {
                allowed_origins: Arc::new(parse_origins(DEFAULT_CORS_ORIGINS)),
                check_host: true,
            },
        )
    }

    async fn send(
        app: &Router,
        method: Method,
        uri: &str,
        extra_headers: &[(&str, &str)],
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
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), 4_000_000)
            .await
            .unwrap();
        (status, headers, String::from_utf8_lossy(&body).to_string())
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
}