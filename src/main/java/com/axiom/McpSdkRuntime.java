package com.axiom;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpServerTransportProvider;
import io.modelcontextprotocol.spec.McpStreamableServerTransportProvider;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.FilterConfig;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.ee10.servlet.FilterHolder;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * MCP transport wiring using the official Model Context Protocol Java SDK.
 * Tool implementations remain in Main; the SDK owns protocol negotiation,
 * JSON-RPC dispatch, validation, notifications, and Streamable HTTP framing.
 */
final class McpSdkRuntime {
    private McpSdkRuntime() {}

    private static final ObjectMapper JSON = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private static McpJsonMapper jsonMapper() {
        return new JacksonMcpJsonMapper(JSON);
    }

    private static McpSyncServer createServer(McpServerTransportProvider transport, McpJsonMapper mapper) {
        return configureServer(McpServer.sync(transport), mapper);
    }

    private static McpSyncServer createServer(McpStreamableServerTransportProvider transport, McpJsonMapper mapper) {
        return configureServer(McpServer.sync(transport), mapper);
    }

    private static McpSyncServer configureServer(McpServer.SyncSpecification<?> builder, McpJsonMapper mapper) {
        builder.serverInfo("axiom-engine", "0.1.0")
            .jsonMapper(mapper)
            .capabilities(McpSchema.ServerCapabilities.builder().tools(false).build());

        JsonNode definitions = Main.toolsList().path("tools");
        for (JsonNode definition : definitions) {
            String name = definition.path("name").asText();
            String description = definition.path("description").asText();
            String schema = definition.path("inputSchema").toString();
            McpSchema.Tool tool = McpSchema.Tool.builder()
                .name(name)
                .description(description)
                .inputSchema(mapper, schema)
                .build();
            builder.toolCall(tool, (exchange, request) -> {
                try {
                    String text = Main.callToolText(name, request.arguments());
                    return McpSchema.CallToolResult.builder()
                        .addTextContent(text)
                        .isError(false)
                        .build();
                } catch (Exception e) {
                    return McpSchema.CallToolResult.builder()
                        .addTextContent(Main.safeMessage(e))
                        .isError(true)
                        .build();
                }
            });
        }
        return builder.build();
    }

    static McpSyncServer createStdioServer(InputStream input, java.io.OutputStream output) {
        McpJsonMapper mapper = jsonMapper();
        StdioServerTransportProvider transport = new StdioServerTransportProvider(mapper, input, output);
        return createServer(transport, mapper);
    }

    static void runStdio() throws Exception {
        java.nio.file.Files.createDirectories(java.nio.file.Paths.get("data/input"));
        java.nio.file.Files.createDirectories(java.nio.file.Paths.get("data/output"));
        R2StorageSync.restore(
            java.nio.file.Paths.get("data/input").toAbsolutePath().normalize(),
            java.nio.file.Paths.get("data/output").toAbsolutePath().normalize());
        CountDownLatch inputClosed = new CountDownLatch(1);
        InputStream input = new FilterInputStream(System.in) {
            @Override
            public int read() throws IOException {
                int value = super.read();
                if (value == -1) inputClosed.countDown();
                return value;
            }

            @Override
            public int read(byte[] bytes, int offset, int length) throws IOException {
                int count = super.read(bytes, offset, length);
                if (count == -1) inputClosed.countDown();
                return count;
            }
        };
        McpSyncServer server = createStdioServer(input, System.out);
        try {
            inputClosed.await();
        } finally {
            server.closeGracefully();
        }
    }

    static void runHttp() throws Exception {
        String token = System.getenv("AXIOM_API_TOKEN");
        if (token == null || token.isBlank()) {
            throw new IllegalStateException("AXIOM_API_TOKEN 환경 변수를 설정해야 HTTP 서버를 시작할 수 있습니다.");
        }
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        java.nio.file.Files.createDirectories(java.nio.file.Paths.get("data/input"));
        java.nio.file.Files.createDirectories(java.nio.file.Paths.get("data/output"));
        R2StorageSync.restore(
            java.nio.file.Paths.get("data/input").toAbsolutePath().normalize(),
            java.nio.file.Paths.get("data/output").toAbsolutePath().normalize());

        Server server = createHttpServer(token, port);
        server.setStopAtShutdown(true);
        server.start();
        System.err.println("Axiom Engine MCP SDK HTTP server listening on port " + port + " at /mcp");
        server.join();
    }

    static Server createHttpServer(String token, int port) throws Exception {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("HTTP bearer token is required.");
        }
        McpJsonMapper mapper = jsonMapper();
        HttpServletStreamableServerTransportProvider transport =
            HttpServletStreamableServerTransportProvider.builder()
                .jsonMapper(mapper)
                .mcpEndpoint("/mcp")
                .maxRequestSize(27 * 1024 * 1024)
                .build();
        createServer(transport, mapper);

        QueuedThreadPool threadPool = new QueuedThreadPool(32, 4);
        Server server = new Server(threadPool);
        ServerConnector connector = new ServerConnector(server);
        connector.setPort(port);
        server.addConnector(connector);

        ServletContextHandler context = new ServletContextHandler();
        context.setContextPath("/");
        context.addServlet(new ServletHolder(new HealthServlet()), "/health");
        context.addServlet(new ServletHolder(transport), "/mcp");
        context.addFilter(new FilterHolder(new BearerAuthFilter(token)), "/mcp",
            EnumSet.of(DispatcherType.REQUEST));
        context.addServlet(new ServletHolder(new ApiKeyAdminServlet()), "/admin/api-keys/*");
        context.addFilter(new FilterHolder(new AdminAuthFilter(token)), "/admin/api-keys/*",
            EnumSet.of(DispatcherType.REQUEST));
        server.setHandler(context);
        return server;
    }

    private static final class HealthServlet extends HttpServlet {
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
            response.setStatus(HttpServletResponse.SC_OK);
            response.setContentType("text/plain; charset=utf-8");
            response.setHeader("Cache-Control", "no-store");
            response.getWriter().write("ok");
        }
    }

    private static final class BearerAuthFilter implements Filter {
        private final byte[] expected;
        private final String allowedOrigin;

        private BearerAuthFilter(String token) {
            this.expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
            this.allowedOrigin = System.getenv("AXIOM_ALLOWED_ORIGIN");
        }

        @Override public void init(FilterConfig filterConfig) {}

        @Override
        public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            HttpServletRequest httpRequest = (HttpServletRequest) request;
            HttpServletResponse httpResponse = (HttpServletResponse) response;
            String origin = httpRequest.getHeader("Origin");
            if (origin != null && (allowedOrigin == null || !allowedOrigin.equals(origin))) {
                httpResponse.sendError(HttpServletResponse.SC_FORBIDDEN);
                return;
            }
            String authorization = httpRequest.getHeader("Authorization");
            byte[] supplied = authorization == null ? new byte[0] : authorization.getBytes(StandardCharsets.UTF_8);
            if (MessageDigest.isEqual(expected, supplied)) {
                chain.doFilter(request, response);
                return;
            }
            if (authorization != null && authorization.startsWith("Bearer axm_live_")) {
                try {
                    if (ApiKeyStore.authenticate(authorization.substring("Bearer ".length()))) {
                        chain.doFilter(request, response);
                        return;
                    }
                } catch (Exception e) {
                    httpResponse.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                        "API key verification storage is unavailable.");
                    return;
                }
            }
            httpResponse.setHeader("WWW-Authenticate", "Bearer");
            httpResponse.sendError(HttpServletResponse.SC_UNAUTHORIZED);
        }

        @Override public void destroy() {}
    }

    /** API-key management is restricted to the legacy owner/master token. */
    private static final class AdminAuthFilter implements Filter {
        private final byte[] expected;
        private final String allowedOrigin;

        private AdminAuthFilter(String token) {
            this.expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
            this.allowedOrigin = System.getenv("AXIOM_ALLOWED_ORIGIN");
        }

        @Override public void init(FilterConfig filterConfig) {}

        @Override
        public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            HttpServletRequest req = (HttpServletRequest) request;
            HttpServletResponse res = (HttpServletResponse) response;
            String origin = req.getHeader("Origin");
            if (origin != null && (allowedOrigin == null || !allowedOrigin.equals(origin))) {
                res.sendError(HttpServletResponse.SC_FORBIDDEN);
                return;
            }
            String authorization = req.getHeader("Authorization");
            byte[] supplied = authorization == null ? new byte[0] : authorization.getBytes(StandardCharsets.UTF_8);
            if (!MessageDigest.isEqual(expected, supplied)) {
                res.setHeader("WWW-Authenticate", "Bearer");
                res.sendError(HttpServletResponse.SC_UNAUTHORIZED);
                return;
            }
            chain.doFilter(request, response);
        }

        @Override public void destroy() {}
    }

    private static final class ApiKeyAdminServlet extends HttpServlet {
        private static final int MAX_BODY_BYTES = 4096;

        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
            try {
                response.setContentType("application/json; charset=utf-8");
                response.setHeader("Cache-Control", "no-store");
                var array = JSON.createArrayNode();
                for (ApiKeyStore.KeyInfo key : ApiKeyStore.list()) {
                    var item = array.addObject();
                    item.put("id", key.id());
                    item.put("name", key.name());
                    item.put("created_at", key.createdAt());
                    item.put("active", key.active());
                    item.put("usage_count", key.usageCount());
                    item.put("last_used_at", key.lastUsedAt());
                }
                JSON.writeValue(response.getOutputStream(), array);
            } catch (Exception e) {
                response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "API key storage is unavailable.");
            }
        }

        @Override
        protected void doPost(HttpServletRequest request, HttpServletResponse response) throws IOException {
            try {
                byte[] body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
                if (body.length > MAX_BODY_BYTES) {
                    response.sendError(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
                    return;
                }
                JsonNode input = JSON.readTree(body);
                String name = input == null ? null : input.path("name").asText(null);
                ApiKeyStore.IssuedKey issued = ApiKeyStore.create(name);
                response.setStatus(HttpServletResponse.SC_CREATED);
                response.setContentType("application/json; charset=utf-8");
                response.setHeader("Cache-Control", "no-store");
                var result = JSON.createObjectNode();
                result.put("id", issued.id());
                result.put("name", issued.name());
                result.put("token", issued.token());
                result.put("created_at", issued.createdAt());
                JSON.writeValue(response.getOutputStream(), result);
            } catch (IllegalArgumentException e) {
                response.sendError(HttpServletResponse.SC_BAD_REQUEST, e.getMessage());
            } catch (Exception e) {
                response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "API key storage is unavailable.");
            }
        }

        @Override
        protected void doDelete(HttpServletRequest request, HttpServletResponse response) throws IOException {
            String path = request.getPathInfo();
            String id = path == null ? "" : path.replace("/", "");
            try {
                if (!ApiKeyStore.revoke(id)) {
                    response.sendError(HttpServletResponse.SC_NOT_FOUND);
                    return;
                }
                response.setStatus(HttpServletResponse.SC_NO_CONTENT);
            } catch (Exception e) {
                response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "API key storage is unavailable.");
            }
        }
    }
}
