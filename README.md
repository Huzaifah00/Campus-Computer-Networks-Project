# Campus Network — Server/Client (TCP + UDP)

A hybrid protocol demo: TCP for reliable inter-campus messages and UDP for heartbeats/broadcasts. Includes an admin UI on the server and a simple console UI on the client.

## Concurrency Approach
- **Server threads:**
  - `TCP accept thread` accepts connections continuously.
  - `Per-client handler threads` perform authentication and route messages.
  - `UDP listener thread` receives heartbeats; logging throttled by IP to reduce spam.
  - Shared state (`g_clients`) protected with a mutex.
- **Client threads:**
  - `Heartbeat thread` sends UDP status every 10s.
  - `TCP receiver thread` prints incoming messages.
  - `UDP receiver thread` displays admin broadcasts.
- Threads are detached; cleanup occurs on disconnect.

## Protocols
- **Auth (TCP):** `Campus:<name>,Pass:<password>,UDPPort:<port>` → server replies `AUTH_SUCCESS` or `AUTH_FAILED`.
- **Message (TCP):** `$send<targetCampus><department><message>` → forwarded as `From:<source>,Dept:<dept>,Msg:<msg>`.
- **Heartbeat (UDP):** `Status:Online,Campus:<name>` every 10 seconds to server.
- **Broadcast (UDP):** `BROADCAST:<text>` from server to each client’s registered UDP port.

## Build & Run (Linux/macOS/WSL)
```bash
# Build
gcc server.c -o server -lpthread
gcc client.c -o client -lpthread

# Run (three terminals)
./server
./client Lahore NU-LHR-123
./client Karachi NU-KHI-456
```

## Demo Flow
- Server: press `1` to view status; `2` to broadcast.
- Client: use menu `1` to send message; `2` to exit.
- Observe heartbeats in server logs every ~10s.

## Windows Notes (cl.exe)
- Current code uses POSIX APIs. For native Windows:
  - Replace `unistd.h` calls (`sleep/usleep/close`) with `Sleep/closesocket`.
  - Initialize Winsock (`WSAStartup/WSACleanup`), include `winsock2.h/ws2tcpip.h`, link `Ws2_32.lib`.
  - Use Windows threads or `pthreads-w32`.



## FAQ
- "Target not found"? Ensure both clients authenticated and names match aliases (e.g., `Karachi`, `NU-KHI`).
- Admin broadcast not received? Client must register UDP port via auth and keep UDP listener running.
