# Nethrune Hub

Open-source homelab management platform.

- `frontend/` — React + TypeScript + Vite + Tailwind CSS
- `backend/` — Rust + Axum

## Quickstart

Two terminals:

```bash
cd backend && cargo run
cd frontend && npm run dev   # first time: npm install
```

Open http://127.0.0.1:5173. Optional settings (password, files root): `backend/.env.example`.