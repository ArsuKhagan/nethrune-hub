import { useEffect, useState } from 'react'
import type { FormEvent } from 'react'

const API_URL = import.meta.env.VITE_API_URL ?? ''
const REFRESH_INTERVAL_MS = 5000
const ROOT_PATH = '/'
const VIEWABLE_EXTENSIONS = ['txt', 'md', 'json', 'yaml', 'yml', 'toml', 'log', 'conf', 'env']

type AuthState = 'checking' | 'required' | 'ok'

interface SystemInfo {
  hostname: string
  os_name: string
  kernel_version: string
  architecture: string
  uptime: number
}

interface DiskUsage {
  name: string
  mount_point: string
  total_space: number
  available_space: number
}

interface SystemResources {
  cpu_usage: number
  memory_total: number
  memory_used: number
  swap_total: number
  swap_used: number
  disks: DiskUsage[]
}

interface Container {
  id: string
  name: string
  image: string
  status: string
}

interface FileEntry {
  name: string
  type: 'file' | 'directory'
  size: number | null
  modified: number
}

function formatBytes(bytes: number): string {
  const gb = bytes / 1024 ** 3
  return `${gb.toFixed(1)} GB`
}

function formatUptime(seconds: number): string {
  const hours = Math.floor(seconds / 3600)
  const minutes = Math.floor((seconds % 3600) / 60)
  return `${hours}h ${minutes}m`
}

function isRunning(status: string): boolean {
  return status.startsWith('Up')
}

function joinPath(base: string, name: string): string {
  return base.endsWith('/') ? `${base}${name}` : `${base}/${name}`
}

function parentPath(path: string): string {
  if (path === ROOT_PATH) return ROOT_PATH
  const trimmed = path.endsWith('/') ? path.slice(0, -1) : path
  const idx = trimmed.lastIndexOf('/')
  if (idx <= 0) return ROOT_PATH
  return trimmed.slice(0, idx)
}

function formatFileSize(bytes: number | null): string {
  if (bytes === null) return ''
  if (bytes < 1024) return `${bytes} B`
  const kb = bytes / 1024
  if (kb < 1024) return `${kb.toFixed(1)} KB`
  const mb = kb / 1024
  if (mb < 1024) return `${mb.toFixed(1)} MB`
  return `${(mb / 1024).toFixed(1)} GB`
}

function formatModified(seconds: number): string {
  return new Date(seconds * 1000).toLocaleString()
}

function isViewable(name: string): boolean {
  if (name === '.env') return true
  const ext = name.split('.').pop()?.toLowerCase() ?? ''
  return VIEWABLE_EXTENSIONS.includes(ext)
}

function App() {
  const [auth, setAuth] = useState<AuthState>('checking')
  const [password, setPassword] = useState('')
  const [loginError, setLoginError] = useState<string | null>(null)
  const [loginBusy, setLoginBusy] = useState(false)

  const [info, setInfo] = useState<SystemInfo | null>(null)
  const [resources, setResources] = useState<SystemResources | null>(null)
  const [containers, setContainers] = useState<Container[] | null>(null)
  const [error, setError] = useState<string | null>(null)

  const [expandedId, setExpandedId] = useState<string | null>(null)
  const [logs, setLogs] = useState<string[] | null>(null)
  const [logsLoading, setLogsLoading] = useState(false)

  const [actionLoading, setActionLoading] = useState<Record<string, boolean>>({})
  const [actionError, setActionError] = useState<Record<string, string>>({})

  const [currentPath, setCurrentPath] = useState(ROOT_PATH)
  const [files, setFiles] = useState<FileEntry[] | null>(null)
  const [filesLoading, setFilesLoading] = useState(false)
  const [filesError, setFilesError] = useState<string | null>(null)

  const [viewingFile, setViewingFile] = useState<string | null>(null)
  const [fileContent, setFileContent] = useState<string | null>(null)
  const [fileContentLoading, setFileContentLoading] = useState(false)
  const [fileContentError, setFileContentError] = useState<string | null>(null)

  function resetData() {
    setInfo(null)
    setResources(null)
    setContainers(null)
    setFiles(null)
    setExpandedId(null)
    setLogs(null)
    setViewingFile(null)
    setFileContent(null)
    setActionError({})
    setCurrentPath(ROOT_PATH)
  }

  function apiFetch(path: string, init: RequestInit = {}) {
    return fetch(`${API_URL}${path}`, { ...init, credentials: 'include' }).then((r) => {
      if (r.status === 401) {
        resetData()
        setAuth('required')
        throw new Error('Unauthorized')
      }
      return r
    })
  }

  function checkSession() {
    return fetch(`${API_URL}/api/auth/session`, { credentials: 'include' })
      .then((r) => {
        setError(null)
        setAuth(r.ok ? 'ok' : 'required')
      })
      .catch(() => setError('Failed to reach backend'))
  }

  function handleLogin(event: FormEvent) {
    event.preventDefault()
    setLoginBusy(true)
    setLoginError(null)

    fetch(`${API_URL}/api/auth/login`, {
      method: 'POST',
      credentials: 'include',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password }),
    })
      .then((r) => {
        if (r.ok) {
          setPassword('')
          setAuth('ok')
        } else if (r.status === 401) {
          setLoginError('Invalid password')
        } else if (r.status === 429) {
          setLoginError('Too many attempts, try again later')
        } else {
          setLoginError('Login failed')
        }
      })
      .catch(() => setLoginError('Failed to reach backend'))
      .finally(() => setLoginBusy(false))
  }

  function handleLogout() {
    fetch(`${API_URL}/api/auth/logout`, { method: 'POST', credentials: 'include' })
      .catch(() => undefined)
      .finally(() => {
        resetData()
        setAuth('checking')
        checkSession()
      })
  }

  function fetchDashboard() {
    return Promise.all([
      apiFetch('/api/system/info').then((r) => r.json()),
      apiFetch('/api/system/resources').then((r) => r.json()),
      apiFetch('/api/docker/containers').then((r) => r.json()),
    ])
      .then(([infoData, resourcesData, containersData]) => {
        setInfo(infoData)
        setResources(resourcesData)
        setContainers(containersData)
        setError(null)
      })
      .catch(() => setError('Failed to reach backend'))
  }

  function fetchFiles(path: string) {
    setFilesLoading(true)
    setFilesError(null)

    apiFetch(`/api/files?path=${encodeURIComponent(path)}`)
      .then((r) => {
        if (!r.ok) throw new Error('Failed to load directory')
        return r.json()
      })
      .then((data) => setFiles(data))
      .catch(() => setFilesError('Failed to load directory'))
      .finally(() => setFilesLoading(false))
  }

  useEffect(() => {
    checkSession()
  }, [])

  useEffect(() => {
    if (auth !== 'ok') return
    fetchDashboard()
    const interval = setInterval(fetchDashboard, REFRESH_INTERVAL_MS)
    return () => clearInterval(interval)
  }, [auth])

  useEffect(() => {
    if (auth !== 'ok') return
    fetchFiles(currentPath)
    setViewingFile(null)
    setFileContent(null)
  }, [currentPath, auth])

  function toggleContainer(id: string) {
    if (expandedId === id) {
      setExpandedId(null)
      setLogs(null)
      return
    }

    setExpandedId(id)
    setLogs(null)
    setLogsLoading(true)

    apiFetch(`/api/docker/containers/${id}/logs`)
      .then((r) => r.json())
      .then((data) => setLogs(data))
      .catch(() => setLogs(['Failed to load logs']))
      .finally(() => setLogsLoading(false))
  }

  function handleAction(id: string, action: 'start' | 'stop') {
    setActionLoading((prev) => ({ ...prev, [id]: true }))
    setActionError((prev) => {
      const next = { ...prev }
      delete next[id]
      return next
    })

    apiFetch(`/api/docker/containers/${id}/${action}`, { method: 'POST' })
      .then((r) => {
        if (!r.ok) throw new Error(`Failed to ${action} container`)
        return fetchDashboard()
      })
      .catch(() =>
        setActionError((prev) => ({ ...prev, [id]: `Failed to ${action} container` })),
      )
      .finally(() => setActionLoading((prev) => ({ ...prev, [id]: false })))
  }

  function openDirectory(name: string) {
    setCurrentPath((prev) => joinPath(prev, name))
  }

  function goBack() {
    setCurrentPath((prev) => parentPath(prev))
  }

  function openFile(name: string) {
    const path = joinPath(currentPath, name)

    if (viewingFile === path) {
      setViewingFile(null)
      setFileContent(null)
      return
    }

    setViewingFile(path)
    setFileContent(null)
    setFileContentError(null)
    setFileContentLoading(true)

    apiFetch(`/api/files/content?path=${encodeURIComponent(path)}`)
      .then((r) => {
        if (!r.ok) throw new Error('Failed to load file')
        return r.json()
      })
      .then((data) => setFileContent(data.content))
      .catch(() => setFileContentError('Failed to load file'))
      .finally(() => setFileContentLoading(false))
  }

  if (auth !== 'ok') {
    return (
      <div className="min-h-screen bg-neutral-950 text-neutral-100 flex items-center justify-center p-8">
        {auth === 'checking' ? (
          <p className={error ? 'text-red-400' : 'text-neutral-400'}>{error ?? 'Loading...'}</p>
        ) : (
          <form onSubmit={handleLogin} className="bg-neutral-900 rounded-lg p-6 w-full max-w-sm">
            <h1 className="text-xl font-semibold mb-4">Nethrune Hub</h1>
            <input
              type="password"
              autoFocus
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder="Password"
              className="w-full px-3 py-2 mb-3 rounded bg-neutral-800 border border-neutral-700 focus:outline-none focus:border-neutral-500"
            />
            {loginError && <p className="text-red-400 text-sm mb-3">{loginError}</p>}
            <button
              type="submit"
              disabled={loginBusy || password === ''}
              className="w-full px-3 py-2 rounded bg-green-700 hover:bg-green-600 disabled:opacity-50 disabled:cursor-not-allowed"
            >
              {loginBusy ? '...' : 'Sign in'}
            </button>
          </form>
        )}
      </div>
    )
  }

  return (
    <div className="min-h-screen bg-neutral-950 text-neutral-100 p-8">
      <div className="flex items-center justify-between mb-6">
        <h1 className="text-2xl font-semibold">Nethrune Hub</h1>
        <button
          onClick={handleLogout}
          className="px-3 py-1 text-sm rounded bg-neutral-700 hover:bg-neutral-600"
        >
          Sign out
        </button>
      </div>

      {error && <p className="text-red-400">{error}</p>}

      {info && (
        <div className="bg-neutral-900 rounded-lg p-4 mb-4">
          <h2 className="text-lg font-medium mb-2">System</h2>
          <p>Hostname: {info.hostname}</p>
          <p>OS: {info.os_name}</p>
          <p>Kernel: {info.kernel_version}</p>
          <p>Architecture: {info.architecture}</p>
          <p>Uptime: {formatUptime(info.uptime)}</p>
        </div>
      )}

      {resources && (
        <div className="bg-neutral-900 rounded-lg p-4 mb-4">
          <h2 className="text-lg font-medium mb-2">Resources</h2>
          <p>CPU: {resources.cpu_usage.toFixed(1)}%</p>
          <p>
            Memory: {formatBytes(resources.memory_used)} / {formatBytes(resources.memory_total)}
          </p>
          <p>
            Swap: {formatBytes(resources.swap_used)} / {formatBytes(resources.swap_total)}
          </p>

          <h3 className="text-md font-medium mt-4 mb-2">Disks</h3>
          {resources.disks.map((disk) => (
            <p key={disk.name}>
              {disk.mount_point} ({disk.name}):{' '}
              {formatBytes(disk.total_space - disk.available_space)} / {formatBytes(disk.total_space)}
            </p>
          ))}
        </div>
      )}

      {containers && (
        <div className="bg-neutral-900 rounded-lg p-4 mb-4">
          <h2 className="text-lg font-medium mb-2">Containers</h2>
          {containers.length === 0 && <p className="text-neutral-400">No containers</p>}
          {containers.map((c) => {
            const running = isRunning(c.status)
            const loading = actionLoading[c.id] ?? false

            return (
              <div key={c.id} className="border-b border-neutral-800 py-2 last:border-none">
                <div className="flex items-center justify-between gap-4">
                  <button
                    onClick={() => toggleContainer(c.id)}
                    className="flex-1 text-left cursor-pointer"
                  >
                    <p className="font-medium">{c.name}</p>
                    <p className="text-sm text-neutral-400">
                      {c.image} — {c.status}
                    </p>
                  </button>

                  <div className="flex gap-2 shrink-0">
                    {!running && (
                      <button
                        onClick={() => handleAction(c.id, 'start')}
                        disabled={loading}
                        className="px-3 py-1 text-sm rounded bg-green-700 hover:bg-green-600 disabled:opacity-50 disabled:cursor-not-allowed"
                      >
                        {loading ? '...' : 'Start'}
                      </button>
                    )}
                    {running && (
                      <button
                        onClick={() => handleAction(c.id, 'stop')}
                        disabled={loading}
                        className="px-3 py-1 text-sm rounded bg-red-700 hover:bg-red-600 disabled:opacity-50 disabled:cursor-not-allowed"
                      >
                        {loading ? '...' : 'Stop'}
                      </button>
                    )}
                  </div>
                </div>

                {actionError[c.id] && (
                  <p className="text-red-400 text-sm mt-1">{actionError[c.id]}</p>
                )}

                {expandedId === c.id && (
                  <div className="mt-2 bg-neutral-950 rounded p-3 max-h-64 overflow-y-auto">
                    {logsLoading && <p className="text-neutral-400 text-sm">Loading logs...</p>}
                    {!logsLoading && logs && logs.length === 0 && (
                      <p className="text-neutral-400 text-sm">No logs</p>
                    )}
                    {!logsLoading &&
                      logs?.map((line, i) => (
                        <p key={i} className="text-xs font-mono text-neutral-300 whitespace-pre-wrap">
                          {line}
                        </p>
                      ))}
                  </div>
                )}
              </div>
            )
          })}
        </div>
      )}

      <div className="bg-neutral-900 rounded-lg p-4">
        <h2 className="text-lg font-medium mb-2">File Browser</h2>

        <div className="flex items-center gap-2 mb-3">
          <button
            onClick={goBack}
            disabled={currentPath === ROOT_PATH || filesLoading}
            className="px-3 py-1 text-sm rounded bg-neutral-700 hover:bg-neutral-600 disabled:opacity-50 disabled:cursor-not-allowed"
          >
            Back
          </button>
          <p className="text-sm text-neutral-400 font-mono truncate">{currentPath}</p>
        </div>

        {filesLoading && <p className="text-neutral-400 text-sm">Loading...</p>}

        {filesError && <p className="text-red-400 text-sm">{filesError}</p>}

        {!filesLoading && !filesError && files && files.length === 0 && (
          <p className="text-neutral-400 text-sm">Empty directory</p>
        )}

        {!filesLoading && !filesError && files && files.length > 0 && (
          <div>
            {files.map((f) => {
              const path = joinPath(currentPath, f.name)
              const viewable = f.type === 'file' && isViewable(f.name)

              return (
                <div key={f.name} className="border-b border-neutral-800 py-2 last:border-none">
                  <div className="flex items-center justify-between">
                    {f.type === 'directory' && (
                      <button
                        onClick={() => openDirectory(f.name)}
                        className="text-left cursor-pointer hover:underline"
                      >
                        📁 {f.name}
                      </button>
                    )}
                    {f.type === 'file' && viewable && (
                      <button
                        onClick={() => openFile(f.name)}
                        className="text-left cursor-pointer hover:underline"
                      >
                        📄 {f.name}
                      </button>
                    )}
                    {f.type === 'file' && !viewable && <span>📄 {f.name}</span>}

                    <span className="text-xs text-neutral-500 shrink-0 ml-4">
                      {f.type === 'file' && formatFileSize(f.size)} · {formatModified(f.modified)}
                    </span>
                  </div>

                  {viewingFile === path && (
                    <div className="mt-2 bg-neutral-950 rounded p-3 max-h-96 overflow-y-auto">
                      {fileContentLoading && (
                        <p className="text-neutral-400 text-sm">Loading file...</p>
                      )}
                      {fileContentError && (
                        <p className="text-red-400 text-sm">{fileContentError}</p>
                      )}
                      {!fileContentLoading && !fileContentError && fileContent !== null && (
                        <pre className="text-xs font-mono text-neutral-300 whitespace-pre-wrap">
                          {fileContent}
                        </pre>
                      )}
                    </div>
                  )}
                </div>
              )
            })}
          </div>
        )}
      </div>
    </div>
  )
}

export default App