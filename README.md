# Jetty 12 HTTP/2 Thread Starvation Bug Reproduction

This project demonstrates a thread starvation bug in Jetty 12.0.22 that occurs during Server-Sent Events (SSE) streaming over HTTP/2.

## The Issue

When HTTP/2 RST_STREAM frames race with the HTTP/2 flusher during SSE streaming, application executor threads become permanently blocked in `Blocker.Shared.block()` and never wake up. This leads to thread pool exhaustion and server unresponsiveness.

**Key characteristics:**
- Affects Jetty 12.0.22 (core) with HTTP/2 12.0.9
- Does NOT occur in Jetty 9.4.53
- Triggered by RST_STREAM arriving while threads are blocked waiting for flow control window
- Threads remain stuck indefinitely (no timeout)

## Project Structure

- **jetty-12/** - Demonstrates the bug in Jetty 12.0.22 (Java 17)
  - Includes `BlockerTimeoutExecutor` and `BlockerTimeoutExecutorV2` workarounds
  - `StandaloneClient.java` - Client to test against remote servers
- **jetty-9.4.53/** - Baseline showing the issue does NOT occur in Jetty 9.4.53 (Java 11)

## Quick Start

### Prerequisites
- Java 17 (for Jetty 12) or Java 11 (for Jetty 9.4.53)
- Maven 3.6+

### Reproduce the Bug (Jetty 12)

```bash
# Build and run the full reproduction
cd jetty-12
mvn clean compile exec:java

# Wait ~65 seconds and observe the output
# You should see threads blocked in Blocker.block()
```

**Expected output:**
```
???>>> Threads blocked in Blocker.*   : 8
???>>> Result: ^^^^^ Bug Reproduced
```

### Verify It Works in Jetty 9.4.53

```bash
# Run the same test on Jetty 9.4.53
cd jetty-9.4.53
mvn clean compile exec:java

# Wait ~65 seconds
# You should see NO blocked threads
```

**Expected output:**
```
???>>> Threads blocked in Blocker.*   : 0
???>>> Result: No threads blocked
```

## How the Reproduction Works

1. **Server Setup:** Starts an HTTP/2 server with 8-thread executor pool and SSE endpoint
2. **Client Setup:** Opens 150 concurrent HTTP/2 streams on a single session (shared flusher)
3. **Flow Control Block:** Sets receive window to 1 byte, causing server writes to block in `Blocker.block()`
4. **Trigger Race:** Fires all 150 RST_STREAM frames simultaneously to race the flusher
5. **Bug Manifests:** In Jetty 12, threads remain permanently stuck; in Jetty 9.4.53, they recover after timeout


## Technical Details

- **Idle Timeout:** 60 seconds
- **Watchdog Timeout:** 61 seconds (idle + min(idle/2, 1000))
- **Stream Count:** 150 (tuned to reliably trigger the race)
- **Receive Window:** 1 byte (forces flow control blocking)
- **Detection Method:** JMX ThreadMXBean with 10-frame stack depth limit

## Environment

- **Jetty 12:** Core 12.0.22, HTTP/2 12.0.9, Java 17
- **Jetty 9:** 9.4.53.v20231009, Java 11
- **Build Tool:** Maven 3.6+

## License

This is a bug reproduction project for demonstration and testing purposes.
