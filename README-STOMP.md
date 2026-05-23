# Assignment 3 — STOMP Emergency Reporting System

A client-server application for broadcasting and aggregating emergency event reports over a custom **STOMP (Simple Text Oriented Messaging Protocol)** implementation. The C++ client connects to a Java server that supports two concurrency models: **thread-per-client** and **reactor (NIO)**.

---

## Architecture overview

See [`architecture.svg`](./architecture.svg) for the full system diagram.

```
┌───────────────────────────── C++ Client ──────────────────────────────┐
│  keyboardInput thread                  communicator thread             │
│  stdin → CONNECT/SUBSCRIBE/SEND  ←→   reads server frames             │
│  UNSUBSCRIBE/DISCONNECT/SEND           CONNECTED / RECEIPT / ERROR /   │
│                                        MESSAGE                         │
│         shared: channelMap · receiptMap · clientsRegistered            │
│                  ConnectionHandler (Boost.Asio TCP socket)             │
└────────────────────────────────────────────────────────────────────────┘
                        TCP — null-byte-delimited STOMP frames
┌───────────────────────────── Java Server ──────────────────────────────┐
│  StompServer ──►  thread-per-client (BaseServer + BlockingHandler)     │
│             └──►  reactor (NIO Selector + ActorThreadPool)             │
│  StompProtocol (per connection) ──► ConnectionsImpl (shared)           │
│  StompEncoderDecoder (byte-by-byte)                                    │
└────────────────────────────────────────────────────────────────────────┘
```

---

## Client — C++

### Source files

| File | Role |
|---|---|
| `StompClient.cpp` | Entry point. Spawns `keyboardInput` and `communicator` threads. Owns shared state. |
| `ConnectionHandler.cpp` | Boost.Asio TCP socket wrapper. `sendFrameAscii` / `getFrameAscii` with null-byte delimiter. |
| `StompFrame.cpp` | Serializes (`toString`) and parses (`parse`) STOMP frames from/to command + headers + body. |
| `StompProtocol.cpp` | Thin client-side protocol helper (topic list, terminate flag). |
| `event.cpp` | Parses JSON event files (`nlohmann/json`) and STOMP frame bodies into `Event` objects. |

### Threading model

The client runs two threads in parallel throughout its lifetime:

**`keyboardInput` thread** — reads `stdin` line by line and translates commands into outbound STOMP frames:

| Command | STOMP frame sent |
|---|---|
| `login <host:port> <user> <pass>` | `CONNECT` |
| `join <channel>` | `SUBSCRIBE` with unique id + receipt |
| `exit <channel>` | `UNSUBSCRIBE` |
| `report <file.json>` | one `SEND` per event in the JSON file |
| `logout` | `DISCONNECT` |
| `summary <channel> <user> <file>` | writes local summary — **no server contact** |

**`communicator` thread** — waits on a `condition_variable` until a user is connected, then loops reading frames from the server:

| Server frame | Action |
|---|---|
| `CONNECTED` | prints login success |
| `RECEIPT` | looks up `receiptMap[receipt-id]` and prints the action description |
| `ERROR` | prints the error, disconnects |
| `MESSAGE` | (received on subscribed channels) parsed and stored in `clientsRegistered` |

### Shared state (mutex-guarded)

- `channelMap` — channel name → subscription id
- `receiptMap` — receipt id → human-readable action string
- `clientsRegistered` — username → `vector<Event>` (used for `summary`)
- `userConnected`, `isRunning` — `std::atomic<bool>` flags
- `condition_variable cv` — signals the communicator when the user logs in

### `summary` command

Runs entirely client-side. Filters `clientsRegistered` for the requested channel and user, sorts events by date/time then name, and writes a text report to disk:

```
Channel germany_fires
Stats:
Total: 3
active: 2
forces arrival at scene: 1

Event Reports:
Report_1:
city: Berlin
date time: 12/07/23 14:30
event name: Factory fire
summary: Firefighters arrived at ...
```

---

## Server — Java

### Entry point

`StompServer` reads two arguments: `port` and `tpc`/`reactor`.

```bash
# Thread-per-client
java -jar server.jar 7777 tpc

# Reactor (NIO)
java -jar server.jar 7777 reactor
```

### Concurrency models

#### Thread-per-client (`BaseServer` + `BlockingConnectionHandler`)

- `ServerSocket.accept()` loop in main thread
- Each accepted connection gets its own `Thread` running `BlockingConnectionHandler`
- `BlockingConnectionHandler` reads bytes synchronously, calls `encdec.decodeNextByte()` until a full frame is assembled, then calls `protocol.process(frame)`
- Writes are synchronized on the handler object

#### Reactor (`Reactor` + `NonBlockingConnectionHandler` + `ActorThreadPool`)

- A single selector thread runs `Selector.select()` in a loop
- `OP_ACCEPT` → creates `NonBlockingConnectionHandler`, registers `OP_READ`
- `OP_READ` → `continueRead()` produces a `Runnable` submitted to `ActorThreadPool`
- `OP_WRITE` → `continueWrite()` drains the `writeQueue`
- `ActorThreadPool` ensures tasks for the **same connection** are never executed concurrently (actor model), while tasks for different connections run in parallel on a fixed-size thread pool

### Protocol layer — `StompProtocol`

One instance per connection, initialized with `start(connectionId, connections)`.

| Incoming frame | Server action |
|---|---|
| `CONNECT` | Check `passCodes`; send `CONNECTED` or `ERROR` |
| `SUBSCRIBE` | `connections.subscribe(channel, connId, subId)`; send `RECEIPT` |
| `UNSUBSCRIBE` | `connections.unsubscribeAll(subId, connId)`; send `RECEIPT` |
| `SEND` | Verify subscription; build `MESSAGE` frame; `connections.send(channel, frame)` |
| `DISCONNECT` | Send `RECEIPT`; `connections.disconnect(id)`; set `shouldTerminate = true` |

### Shared server state — `ConnectionsImpl`

Thread-safe via `ConcurrentHashMap` and `synchronized` methods:

| Map | Key | Value |
|---|---|---|
| `connected` | connection id | `ConnectionHandler<T>` |
| `isConnected` | connection id | `Boolean` |
| `channels` | channel name | `Set<subId>` |
| `idtosub` | connection id | subscription id |
| `subtoid` | subscription id | connection id |
| `passCodes` | username | password |

Factory methods produce ready-to-send frames: `CONNECTEDFrame()`, `MESSAGEFrame()`, `RECEIPTFrame()`, `ERRORFrame()`.

### Encoding/decoding — `StompEncoderDecoder`

- `decodeNextByte(byte)` — accumulates bytes in a growing array; returns a complete `StompFrame` when `\0` is encountered
- `encode(StompFrame)` — serializes `command\nheaders\n\nbody\0` to `byte[]`

---

## STOMP frame format

```
COMMAND\n
header1:value1\n
header2:value2\n
\n
body\0
```

Key frames used:

| Frame | Direction | Headers |
|---|---|---|
| `CONNECT` | C → S | `login`, `passcode`, `host`, `accept-version` |
| `CONNECTED` | S → C | `version` |
| `SUBSCRIBE` | C → S | `destination`, `id`, `receipt` |
| `UNSUBSCRIBE` | C → S | `id`, `receipt` |
| `SEND` | C → S | `destination` |
| `MESSAGE` | S → C | `destination`, `subscription`, `message-id` |
| `DISCONNECT` | C → S | `receipt` |
| `RECEIPT` | S → C | `receipt-id` |
| `ERROR` | S → C | `message`, `receipt-id` |

---

## How to build and run

### Server (Java / Maven)

```bash
cd server
mvn package
java -jar target/server.jar <port> <tpc|reactor>
```

### Client (C++ / Boost.Asio)

```bash
cd client
make
./StompESClient
```

First input must be a `login` command:

```
login <host>:<port> <username> <password>
```

---

## Class / file map

```
server/
  src/main/java/bgu/spl/net/
    api/
      MessageEncoderDecoder.java     — encode/decode interface
      MessagingProtocol.java         — protocol lifecycle interface
      StompMessagingProtocol.java    — adds start(id, connections)
    impl/stomp/
      StompServer.java               — main: picks TPC or Reactor
      StompProtocol.java             — handles all STOMP commands
      StompEncoderDecoder.java       — byte-stream ↔ StompFrame
      StompFrame.java                — frame data class
    srv/
      Server.java                    — factory: threadPerClient / reactor
      BaseServer.java                — blocking accept loop
      Reactor.java                   — NIO selector loop
      BlockingConnectionHandler.java — sync read/write per-thread
      NonBlockingConnectionHandler.java — async read/write with writeQueue
      ActorThreadPool.java           — per-actor task serialization
      ConnectionsImpl.java           — shared connection/subscription state
      Connections.java               — send / disconnect interface
      ConnectionHandler.java         — send interface for handlers

client/
  src/
    StompClient.cpp      — main, two threads, command dispatch
    ConnectionHandler.cpp — Boost.Asio TCP socket
    StompFrame.cpp        — serialize / parse
    StompProtocol.cpp     — client-side protocol helper
    event.cpp             — JSON parsing, Event model
  include/
    ConnectionHandler.h · StompFrame.h · StompProtocol.h · event.h
    json.hpp              — nlohmann/json (header-only)
```
