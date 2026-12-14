# Fly Together API

Go HTTP and native WebSocket server. Run with `go run .` and test with `go test ./...`.

Environment:

- `PORT`: listen port, default `3001`.
- `DATA_DIR`: directory for `uploads/`, `covers/`, and `saved-tracks.json`; default current working directory.

Routes: `/api/*`, `/upload`, `/uploads/*`, `/covers/*`, and `/ws`. The WebSocket protocol sends JSON objects with `event` and `data` fields. The server allows cross-origin requests for independently hosted frontends.

The existing media and library files are local data. Copy them with this project when moving it to another server; they are intentionally ignored by Git.

## Docker Compose

Start the API on its own from this directory:

```bash
docker compose up --build -d
```

The API is available at `http://localhost:3001`. Set `API_PORT` to change the host port. The current directory is mounted at `/data`, so existing uploads, covers, and the saved library remain available and persist on the host. For the complete frontend and API stack, run `docker compose up --build -d` from the sibling `fly-together` directory instead.
