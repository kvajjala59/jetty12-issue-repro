package repro;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.http2.ErrorCode;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.Promise;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reproduces: HTTP/2 SSE thread starvation — Blocker.Shared.block() permanently
 * blocks ApplicationTaskExecutor threads when RST_STREAM races the HTTP/2 flusher.
 * <p>
 * Method: open CONCURRENT streams on ONE shared session (one shared flusher),
 * then fire ALL RST_STREAMs simultaneously to race the flusher's callback queue.
 */
public class JettyIssueRepro {

    private static final Logger log = LoggerFactory.getLogger(JettyIssueRepro.class);
    private static final int PORT = 19191;
    private static final int STREAM_COUNT = 150;

    private static final AtomicInteger threadCounter  = new AtomicInteger();
    private static final AtomicInteger streamsStarted = new AtomicInteger();

    public static void main(String[] args) throws Exception {
        log.info("[Main] Starting server");
        Server server = startServer();
        Thread.sleep(500);

        log.info("[Main] Starting HTTP/2 client");
        HTTP2Client client = new HTTP2Client();
        // set the receive window size to 1 byte so
        // the server is waiting to flush
        client.setInitialStreamRecvWindow(1);
        client.start();

        try {
            simulate(client);
        } finally {
            client.stop();
            server.stop();
        }
    }

    static void simulate(HTTP2Client client) throws Exception {
        // Simulation: all streams on ONE session, all RST_STREAMs fired simultaneously
        log.info("\n[Simulation] Opening {} concurrent streams on ONE session", STREAM_COUNT);

        // One session uses one shared HTTP/2 flusher
        CompletableFuture<Session> sf = new CompletableFuture<>();
        client.connect(
                new InetSocketAddress("localhost", PORT),
                new Session.Listener() {},
                new Promise<>() {
                    @Override
                    public void succeeded(Session s) {
                        sf.complete(s);
                    }

                    @Override
                    public void failed(Throwable x) {
                        sf.completeExceptionally(x);
                    }
                }
        );
        Session session = sf.get(5, TimeUnit.SECONDS);
        log.info("[Simulation] Session established: {}", session);

        // Open all streams before sending RST_STREAM
        List<Stream> streams = new ArrayList<>();
        for (int i = 0; i < STREAM_COUNT; i++) {
            streams.add(openStream(session));
        }
        log.info("[Simulation] All {} streams open. Waiting for server threads to block",
                streams.size());

        // Let all server threads reach bc.block()
        Thread.sleep(600);

        // Fire ALL RST_STREAMs simultaneously — race the shared flusher
        log.info("[Simulation] Firing all RST_STREAMs simultaneously");
        CountDownLatch rstStreams = new CountDownLatch(streams.size());

        for (Stream stream : streams) {
            new Thread(() -> {
                stream.reset(new ResetFrame(stream.getId(), ErrorCode.CANCEL_STREAM_ERROR.code), Callback.NOOP);
                rstStreams.countDown();
            }, "rst-sender-" + stream.getId()).start();
        }

        boolean completed = false;
        try {
            completed = rstStreams.await(5, TimeUnit.SECONDS);
            if (completed) {
                log.info("[Simulation] All RST_STREAMs sent.");
            } else {
                log.error("[Simulation] Timeout occurred. Not all RST_STREAMs sent.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("[Simulation] Waiting thread interrupted.", e);
        }

        if (!completed) {
            // rst_streams didn't finish
            log.error("[Simulation]  Cannot proceed due to interruption.");
            throw new Exception("Could not start the simulation");
        }

        // Allow time for Jetty to process
        Thread.sleep(3000);

        int blocked = printBlockedThreads();
        String sb = String.format("%n>>> Streams opened               : %d%n", streamsStarted.get()) +
                String.format(">>> Threads blocked in Blocker.*   : %d%n", blocked) +
                String.format(">>> Result: %s%n%n", blocked > 0 ? "^^^^^ Bug Reproduced" : "No threads blocked");
        log.info("\n\n=== THREAD DUMP ===\n{}", sb);

    }

    static Server startServer() throws Exception {
        // Server: Blocker.Shared on separate executor (matches production)
        Server server = new Server();
        HTTP2CServerConnectionFactory h2c =
                new HTTP2CServerConnectionFactory(new HttpConfiguration());
        h2c.setMaxConcurrentStreams(256);
        ServerConnector connector = new ServerConnector(server, h2c);
        connector.setPort(PORT);
        server.addConnector(connector);

        // Simulating Spring ApplicationTaskExecutor
        ExecutorService appTaskExecutor = Executors.newFixedThreadPool(
                8, // The number of threads in task executor
                r -> new Thread(r, "task-" + threadCounter.incrementAndGet())
        );

        // matches Spring's actual code path
        ServletContextHandler ctx = new ServletContextHandler();
        ctx.setContextPath("/");

        ServletHolder servletHolder = new ServletHolder(new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest req, HttpServletResponse resp)
                    throws IOException {
                resp.setContentType("text/event-stream");
                resp.setHeader("Cache-Control", "no-cache");
                resp.flushBuffer(); // send headers immediately

                // response.getOutputStream() returns HttpOutput — exact Spring path
                ServletOutputStream out = resp.getOutputStream();
                AsyncContext asyncContext = req.startAsync();
                asyncContext.setTimeout(0);

               log.info("[Server] stream started: thread={}", Thread.currentThread().getName());
                streamsStarted.incrementAndGet();

                appTaskExecutor.submit(() -> {
                    try {
                        while (!Thread.currentThread().isInterrupted()) {
                            out.write(("data: " + "x".repeat(4096) + "\n\n").getBytes());
                            out.flush();
                        }
                        asyncContext.complete();
                    } catch (Exception e) {
                        log.info("[Server] unblocked: thread={} exception={}%n", Thread.currentThread().getName(), e.getClass().getSimpleName());
                        asyncContext.complete();
                    }
                });
            }
        });

        servletHolder.setAsyncSupported(true);
        ctx.addServlet(servletHolder, "/sse");
        server.setHandler(ctx);
        server.start();
        log.info("[Server] Started on port {}", PORT);
        return server;
    }


    static Stream openStream(Session session) throws Exception {
        MetaData.Request meta = getRequestMetadata();
        CompletableFuture<Stream> stf = new CompletableFuture<>();
        session.newStream(
                new HeadersFrame(meta, null, false),
                new Promise<>() {
                    @Override
                    public void succeeded(Stream s) {
                        stf.complete(s);
                    }

                    @Override
                    public void failed(Throwable x) {
                        stf.completeExceptionally(x);
                    }
                },
                new Stream.Listener() {
                    @Override
                    public void onDataAvailable(Stream stream) {
                        // don't consume — no WINDOW_UPDATE sent
                    }
                }
        );
        Stream stream = stf.get(5, TimeUnit.SECONDS);
        log.info("[Client] stream {} open", stream.getId());
        return stream;
    }

    static MetaData.Request getRequestMetadata() {
        return new MetaData.Request(
                "GET",
                HttpURI.from("http://localhost:" + PORT + "/sse"),
                HttpVersion.HTTP_2,
                HttpFields.build().put(HttpHeader.ACCEPT, "text/event-stream").asImmutable()
        );
    }

    static int printBlockedThreads() {
        ThreadMXBean tmx = ManagementFactory.getThreadMXBean();
        int count = 0;
        StringBuilder stringBuilder = new StringBuilder();
        boolean blockedThreadsFound = false;
        for (ThreadInfo ti : tmx.dumpAllThreads(true, true)) {
            String dump = ti.toString();

            boolean inBlocker = dump.contains("Blocker") && dump.contains(".block(");
            boolean waiting   = ti.getThreadState() == Thread.State.WAITING
                    || ti.getThreadState() == Thread.State.TIMED_WAITING;

            if (inBlocker && waiting) {
                blockedThreadsFound = true;
                StringBuilder sb = new StringBuilder()
                        .append(String.format("BLOCKED: %s [%s]%n", ti.getThreadName(), ti.getThreadState()));
                for (StackTraceElement el : ti.getStackTrace())
                    sb.append(String.format("\tat %s%n", el));
                sb.append("\n");
                stringBuilder.append(sb);
                count++;
            }
        }

        if (blockedThreadsFound) {
            log.info("BlockingThreads\n\n{}\n", stringBuilder);
        }
        return count;
    }
}