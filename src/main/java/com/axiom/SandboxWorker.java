package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

public final class SandboxWorker {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_REQUEST_BYTES = 400 * 1024;
    private static final int MAX_OUTPUT_BYTES = 64 * 1024;

    private SandboxWorker() { }

    public static void main(String[] args) throws Exception {
        String token = System.getenv("AXIOM_SANDBOX_WORKER_TOKEN");
        if (token == null || token.length() < 32) throw new IllegalStateException("AXIOM_SANDBOX_WORKER_TOKEN must contain at least 32 characters.");
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8090"));
        HttpServer server = createServer(token, port);
        server.start();
        System.err.println("Axiom Sandbox Worker listening on port " + port);
    }

    @FunctionalInterface
    interface JavaRunner {
        ObjectNode run(String code, int timeout) throws Exception;
    }

    static HttpServer createServer(String token, int port) throws IOException {
        return createServer(token, port, SandboxWorker::runJava);
    }

    static HttpServer createServer(String token, int port, JavaRunner runner) throws IOException {
        if (token == null || token.length() < 32) throw new IllegalArgumentException("Worker token must contain at least 32 characters.");
        Objects.requireNonNull(runner, "runner");
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        ThreadPoolExecutor executions = new ThreadPoolExecutor(2, 2, 30L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(8),
            task -> { Thread thread = new Thread(task, "axiom-sandbox-execution"); thread.setDaemon(true); return thread; },
            new ThreadPoolExecutor.AbortPolicy());
        ThreadPoolExecutor httpExecutor = new ThreadPoolExecutor(16, 16, 30L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64),
            task -> { Thread thread = new Thread(task, "axiom-sandbox-http"); thread.setDaemon(true); return thread; },
            new ThreadPoolExecutor.AbortPolicy());
        httpExecutor.allowCoreThreadTimeOut(true);
        server.setExecutor(httpExecutor);
        executions.allowCoreThreadTimeOut(true);
        server.createContext("/health", exchange -> {
            try {
                if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                    exchange.getResponseHeaders().set("Allow", "GET");
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                sendText(exchange, 200, "ok");
            } finally { exchange.close(); }
        });
        server.createContext("/execute", exchange -> handleExecute(exchange, token, executions, runner));
        return new ManagedHttpServer(server, httpExecutor, executions);
    }

    static final class ManagedHttpServer extends HttpServer {
        private final HttpServer delegate;
        private final ExecutorService httpExecutor;
        private final ExecutorService executionExecutor;

        ManagedHttpServer(HttpServer delegate, ExecutorService httpExecutor, ExecutorService executionExecutor) {
            this.delegate = delegate;
            this.httpExecutor = httpExecutor;
            this.executionExecutor = executionExecutor;
        }

        @Override public void bind(InetSocketAddress address, int backlog) throws IOException {
            delegate.bind(address, backlog);
        }
        @Override public void start() { delegate.start(); }
        @Override public void setExecutor(Executor executor) { delegate.setExecutor(executor); }
        @Override public Executor getExecutor() { return delegate.getExecutor(); }
        @Override public com.sun.net.httpserver.HttpContext createContext(String path, com.sun.net.httpserver.HttpHandler handler) {
            return delegate.createContext(path, handler);
        }
        @Override public com.sun.net.httpserver.HttpContext createContext(String path, com.sun.net.httpserver.HttpHandler handler,
                                                                           com.sun.net.httpserver.Authenticator authenticator) {
            return delegate.createContext(path, handler, authenticator);
        }
        @Override public void removeContext(String path) throws IllegalArgumentException {
            delegate.removeContext(path);
        }
        @Override public void removeContext(com.sun.net.httpserver.HttpContext context) {
            delegate.removeContext(context);
        }
        @Override public InetSocketAddress getAddress() { return delegate.getAddress(); }

        @Override public void stop(int delay) {
            try {
                delegate.stop(delay);
            } finally {
                httpExecutor.shutdownNow();
                executionExecutor.shutdownNow();
            }
        }

        boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            long deadline = System.nanoTime() + unit.toNanos(timeout);
            boolean httpDone = httpExecutor.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            boolean executionDone = executionExecutor.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            return httpDone && executionDone;
        }
    }

    private static void handleExecute(HttpExchange exchange, String token,
                                      ThreadPoolExecutor executions, JavaRunner runner) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "POST");
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            String expected = "Bearer " + token;
            if (authorization == null || !MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), authorization.getBytes(StandardCharsets.UTF_8))) {
                exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
                exchange.sendResponseHeaders(401, -1);
                return;
            }
            String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
            if (contentType == null || !"application/json".equals(contentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT))) {
                exchange.sendResponseHeaders(415, -1);
                return;
            }
            byte[] body;
            try (InputStream input = exchange.getRequestBody()) { body = input.readNBytes(MAX_REQUEST_BYTES + 1); }
            if (body.length > MAX_REQUEST_BYTES) { exchange.sendResponseHeaders(413, -1); return; }
            JsonNode request;
            try { request = JSON.readTree(body); }
            catch (Exception e) { sendJson(exchange, 400, error("Invalid JSON.")); return; }
            if (request == null || !request.isObject()
                    || !request.path("language").isTextual()
                    || !"java".equalsIgnoreCase(request.path("language").asText())) {
                sendJson(exchange, 400, error("Only Java execution is supported.")); return;
            }
            JsonNode codeNode = request.get("code");
            JsonNode timeoutNode = request.get("timeout_seconds");
            if (codeNode == null || !codeNode.isTextual()
                    || (timeoutNode != null && (!timeoutNode.isIntegralNumber() || !timeoutNode.canConvertToInt()))) {
                sendJson(exchange, 400, error("Invalid code or timeout.")); return;
            }
            String code = codeNode.asText();
            int timeout = timeoutNode == null ? 10 : timeoutNode.asInt();
            if (code.isBlank() || code.getBytes(StandardCharsets.UTF_8).length > 65536 || timeout < 1 || timeout > 30) {
                sendJson(exchange, 400, error("Invalid code or timeout.")); return;
            }
            Future<ObjectNode> execution;
            try {
                execution = executions.submit(() -> runner.run(code, timeout));
            } catch (RejectedExecutionException saturated) {
                sendJson(exchange, 503, error("Sandbox worker is busy. Retry later."));
                return;
            }
            try {
                sendJson(exchange, 200, execution.get(timeout + 5L, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                execution.cancel(true);
                Thread.currentThread().interrupt();
                throw new IOException("Sandbox request interrupted.", interrupted);
            } catch (TimeoutException timedOut) {
                execution.cancel(true);
                sendJson(exchange, 504, error("Sandbox execution deadline exceeded."));
            } catch (ExecutionException failed) {
                sendJson(exchange, 500, error("Sandbox execution failed."));
            }
        } catch (Exception e) {
            if (!(e instanceof IOException)) sendJson(exchange, 500, error("Sandbox execution failed."));
        } finally { exchange.close(); }
    }

    private static ObjectNode runJava(String code, int timeout) throws Exception {
        String image = System.getenv().getOrDefault("AXIOM_SANDBOX_IMAGE", "axiom-java-sandbox:latest");
        if (!image.matches("[a-zA-Z0-9._/:@-]{1,200}")) throw new IllegalArgumentException("Invalid sandbox image.");
        Path work = Files.createTempDirectory("axiom-worker-");
        String containerName = "axiom-sandbox-run-" + UUID.randomUUID();
        Process process = null;
        BoundedOutputCollector stdout = null;
        BoundedOutputCollector stderr = null;
        try {
            Files.setPosixFilePermissions(work,
                java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-xr-x"));
            Path source = work.resolve("Main.java");
            Files.writeString(source, code, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
            Files.setPosixFilePermissions(source,
                java.nio.file.attribute.PosixFilePermissions.fromString("r--r--r--"));
            List<String> command = List.of(
                "docker", "run", "--rm", "--name", containerName, "--network=none",
                "--memory=128m", "--memory-swap=128m", "--cpus=0.5", "--pids-limit=32",
                "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
                "--user=10001:10001", "--ulimit", "nofile=64:64",
                "--ulimit", "fsize=10485760:10485760", "--tmpfs", "/tmp:rw,nosuid,size=64m",
                "--mount", "type=bind,src=" + source.toAbsolutePath() + ",dst=/workspace/Main.java,readonly",
                "--workdir", "/workspace", image, "sh", "-c",
                "mkdir -p /tmp/classes && javac -proc:none -d /tmp/classes Main.java && java -Xms16m -Xmx64m -cp /tmp/classes Main"
            );
            process = new ProcessBuilder(command).start();
            stdout = new BoundedOutputCollector(process.getInputStream(), "axiom-sandbox-stdout");
            stderr = new BoundedOutputCollector(process.getErrorStream(), "axiom-sandbox-stderr");
            stdout.start();
            stderr.start();
            boolean finished;
            try {
                finished = process.waitFor(timeout, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                terminateProcess(process);
                closeCollectors(stdout, stderr);
                Thread.currentThread().interrupt();
                throw interrupted;
            }
            if (!finished) terminateProcess(process);
            closeCollectors(stdout, stderr);
            ObjectNode result = JSON.createObjectNode();
            result.put("success", finished && process.exitValue() == 0);
            result.put("timed_out", !finished);
            if (finished) result.put("exit_code", process.exitValue());
            result.put("stdout", stdout.value());
            result.put("stderr", stderr.value());
            return result;
        } finally {
            if (process != null && process.isAlive()) terminateProcess(process);
            closeCollectors(stdout, stderr);
            // docker run may have been killed while its container was still alive.
            stopContainer(containerName);
            try (var paths = Files.walk(work)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try { Files.deleteIfExists(path); } catch (IOException ignored) { }
                });
            }
        }
    }

    private static void closeCollectors(BoundedOutputCollector... collectors) {
        boolean interrupted = Thread.currentThread().isInterrupted();
        if (!interrupted) {
            for (BoundedOutputCollector collector : collectors) {
                if (collector == null) continue;
                try { collector.join(1000); }
                catch (InterruptedException failure) { interrupted = true; break; }
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
        for (BoundedOutputCollector collector : collectors) {
            if (collector == null || !collector.isAlive()) continue;
            try { collector.closeInput(); } catch (IOException ignored) { }
            if (!interrupted) {
                try { collector.join(1000); }
                catch (InterruptedException failure) { interrupted = true; Thread.currentThread().interrupt(); }
            }
        }
    }

    private static final class BoundedOutputCollector extends Thread {
        private final InputStream input;
        private final ByteArrayOutputStream output = new ByteArrayOutputStream();
        private volatile boolean truncated;

        private BoundedOutputCollector(InputStream input, String name) {
            super(name);
            this.input = input;
            setDaemon(true);
        }

        @Override public void run() {
            try (input) {
                byte[] buffer = new byte[4096];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    int remaining = MAX_OUTPUT_BYTES - output.size();
                    int allowed = Math.min(count, Math.max(0, remaining));
                    if (allowed > 0) output.write(buffer, 0, allowed);
                    if (allowed < count) truncated = true;
                }
            } catch (IOException ignored) { }
        }

        private void closeInput() throws IOException { input.close(); }

        private String value() {
            String value = output.toString(StandardCharsets.UTF_8);
            return truncated ? value + "\\n[output truncated]" : value;
        }
    }

    private static void terminateProcess(Process process) {
        if (process == null || !process.isAlive()) return;
        process.destroy();
        try {
            if (!process.waitFor(500, TimeUnit.MILLISECONDS)) {
                process.destroyForcibly();
                process.waitFor(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException interrupted) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }

    private static String readBoundedFile(Path file) throws IOException {
        if (!Files.exists(file)) return "";
        try (InputStream input = Files.newInputStream(file);
             ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int total = 0;
            boolean truncated = false;
            int count;
            while ((count = input.read(buffer)) != -1) {
                int allowed = Math.min(count, Math.max(0, MAX_OUTPUT_BYTES - total));
                if (allowed > 0) output.write(buffer, 0, allowed);
                total += allowed;
                if (allowed < count) truncated = true;
            }
            String value = output.toString(StandardCharsets.UTF_8);
            return truncated ? value + "\n[output truncated]" : value;
        }
    }

    private static void stopContainer(String name) {
        runDockerCleanup("kill", name);
        runDockerCleanup("rm", "-f", name);
    }

    private static void runDockerCleanup(String... arguments) {
        List<String> command = new ArrayList<>();
        command.add("docker");
        command.addAll(Arrays.asList(arguments));
        Process cleanup = null;
        try {
            cleanup = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
            if (!cleanup.waitFor(2, TimeUnit.SECONDS)) terminateProcess(cleanup);
        } catch (Exception ignored) {
            if (cleanup != null) terminateProcess(cleanup);
        }
    }

    private static ObjectNode error(String message) {
        ObjectNode result = JSON.createObjectNode(); result.put("success", false); result.put("error", message); return result;
    }
    private static void sendJson(HttpExchange exchange, int status, ObjectNode value) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) { output.write(bytes); }
    }
    private static void sendText(HttpExchange exchange, int status, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) { output.write(bytes); }
    }
}
