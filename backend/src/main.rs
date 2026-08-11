use axum::{
    extract::Path,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use bollard::container::LogOutput;
use bollard::query_parameters::{
    ListContainersOptionsBuilder, LogsOptionsBuilder, StartContainerOptions,
    StopContainerOptionsBuilder,
};
use bollard::Docker;
use futures_util::stream::StreamExt;
use serde::Serialize;
use std::collections::HashSet;
use sysinfo::{Disks, System};
use tower_http::cors::CorsLayer;
use axum::extract::Query;
use serde::Deserialize;
use std::path::PathBuf;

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
    let mut sys = System::new_all();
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

#[derive(Serialize)]
struct ContainerSummary {
    id: String,
    name: String,
    image: String,
    status: String,
}

async fn docker_containers() -> Result<Json<Vec<ContainerSummary>>, (StatusCode, String)> {
    let docker = Docker::connect_with_socket_defaults()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let options = ListContainersOptionsBuilder::default().all(true).build();

    let containers = docker
        .list_containers(Some(options))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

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

async fn container_logs(
    Path(id): Path<String>,
) -> Result<Json<Vec<String>>, (StatusCode, String)> {
    let docker = Docker::connect_with_socket_defaults()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let options = LogsOptionsBuilder::default()
        .stdout(true)
        .stderr(true)
        .tail("100")
        .build();

    let mut stream = docker.logs(&id, Some(options));
    let mut lines = Vec::new();

    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(output) => lines.extend(format_log_lines(output)),
            Err(e) => return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
        }
    }

    Ok(Json(lines))
}

fn format_log_lines(output: LogOutput) -> Vec<String> {
    output.to_string().lines().map(|l| l.to_string()).collect()
}

async fn start_container(Path(id): Path<String>) -> Result<StatusCode, (StatusCode, String)> {
    let docker = Docker::connect_with_socket_defaults()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    docker
        .start_container(&id, None::<StartContainerOptions>)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(StatusCode::OK)
}

async fn stop_container(Path(id): Path<String>) -> Result<StatusCode, (StatusCode, String)> {
    let docker = Docker::connect_with_socket_defaults()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let options = StopContainerOptionsBuilder::default().build();

    docker
        .stop_container(&id, Some(options))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(StatusCode::OK)
}

#[derive(Deserialize)]
struct FilesQuery {
    path: String,
}

#[derive(Serialize)]
struct FileEntry {
    name: String,
    #[serde(rename = "type")]
    entry_type: String,
    size: Option<u64>,
    modified: u64,
}

async fn list_files(
    Query(params): Query<FilesQuery>,
) -> Result<Json<Vec<FileEntry>>, (StatusCode, String)> {
    let path = PathBuf::from(&params.path);

    if !path.is_dir() {
        return Err((StatusCode::BAD_REQUEST, "Path is not a directory".to_string()));
    }

    let entries = std::fs::read_dir(&path)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let mut result = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let metadata = entry
            .metadata()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let is_dir = metadata.is_dir();

        let modified = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);

        result.push(FileEntry {
            name: entry.file_name().to_string_lossy().to_string(),
            entry_type: if is_dir { "directory".to_string() } else { "file".to_string() },
            size: if is_dir { None } else { Some(metadata.len()) },
            modified,
        });
    }

    Ok(Json(result))
}

const ALLOWED_TEXT_EXTENSIONS: &[&str] = &[
    "txt", "md", "json", "yaml", "yml", "toml", "log", "conf", "env",
];
const MAX_TEXT_FILE_SIZE: u64 = 1_048_576;

#[derive(Deserialize)]
struct FileContentQuery {
    path: String,
}

#[derive(Serialize)]
struct FileContent {
    content: String,
}

fn is_allowed_text_file(path: &std::path::Path) -> bool {
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if file_name == ".env" {
        return true;
    }
    path.extension()
        .and_then(|e| e.to_str())
        .map(|ext| ALLOWED_TEXT_EXTENSIONS.contains(&ext.to_lowercase().as_str()))
        .unwrap_or(false)
}

async fn read_file_content(
    Query(params): Query<FileContentQuery>,
) -> Result<Json<FileContent>, (StatusCode, String)> {
    let path = PathBuf::from(&params.path);

    if !path.is_file() {
        return Err((StatusCode::BAD_REQUEST, "Path is not a file".to_string()));
    }

    if !is_allowed_text_file(&path) {
        return Err((StatusCode::BAD_REQUEST, "File type not supported".to_string()));
    }

    let metadata = std::fs::metadata(&path)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    if metadata.len() > MAX_TEXT_FILE_SIZE {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, "File too large".to_string()));
    }

    let content = std::fs::read_to_string(&path)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(Json(FileContent { content }))
}

#[tokio::main]
async fn main() {
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/api/system/info", get(system_info))
        .route("/api/system/resources", get(system_resources))
        .route("/api/docker/containers", get(docker_containers))
        .route("/api/docker/containers/:id/logs", get(container_logs))
        .route("/api/docker/containers/:id/start", post(start_container))
        .route("/api/docker/containers/:id/stop", post(stop_container))
        .route("/api/files", get(list_files))
        .route("/api/files/content", get(read_file_content))
        .layer(CorsLayer::permissive());

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080")
        .await
        .unwrap();

    axum::serve(listener, app).await.unwrap();
}