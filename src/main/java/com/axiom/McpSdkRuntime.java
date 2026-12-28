package com.axiom;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import io.modelcontextprotocol.common.McpTransportContext;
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
    private static final String CALLER = "axiom.caller";

    /** Resolves an API key to its caller, or null when it is not valid. */
    interface KeyAuthenticator { Caller authenticate(String token) throws Exception; }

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
        builder.serverInfo("axiom-engine", "0.3.0")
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
                    String text = Main.callToolText(name, request.arguments(), callerOf(exchange.transportContext()));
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

    /** The HTTP filter always sets a caller. STDIO has no requests and is the local owner. */
    private static Caller callerOf(McpTransportContext context) {
        return context != null && context.get(CALLER) instanceof Caller caller ? caller : Caller.FULL;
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
        return createHttpServer(token, port, ApiKeyStore::authenticate);
    }

    static Server createHttpServer(String token, int port, KeyAuthenticator keys) throws Exception {
        return createHttpServer(token, port, keys,
            new ApiKeyRateLimiter(configuredApiKeyRateLimit(), 60_000, 4096, System::currentTimeMillis));
    }

    static Server createHttpServer(String token, int port, KeyAuthenticator keys,
                                   ApiKeyRateLimiter rateLimiter) throws Exception {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("HTTP bearer token is required.");
        }
        McpJsonMapper mapper = jsonMapper();
        HttpServletStreamableServerTransportProvider transport =
            HttpServletStreamableServerTransportProvider.builder()
                .jsonMapper(mapper)
                .mcpEndpoint("/mcp")
                .maxRequestSize(27 * 1024 * 1024)
                .contextExtractor(request -> {
                    Object caller = request.getAttribute(CALLER);
                    if (caller == null) throw new IllegalStateException("Unauthenticated MCP request.");
                    return McpTransportContext.create(Map.of(CALLER, caller));
                })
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
        context.addFilter(new FilterHolder(new BearerAuthFilter(token, keys, rateLimiter)), "/mcp",
            EnumSet.of(DispatcherType.REQUEST));
        context.addServlet(new ServletHolder(new AdminConsoleServlet()), "/admin/console");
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

        private final KeyAuthenticator keys;
        private final ApiKeyRateLimiter rateLimiter;

        private BearerAuthFilter(String token, KeyAuthenticator keys, ApiKeyRateLimiter rateLimiter) {
            this.keys = keys;
            this.rateLimiter = rateLimiter;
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
                request.setAttribute(CALLER, Caller.FULL);
                chain.doFilter(request, response);
                return;
            }
            if (authorization != null && authorization.startsWith("Bearer axm_live_")) {
                Caller caller;
                try {
                    caller = keys.authenticate(authorization.substring("Bearer ".length()));
                } catch (Exception e) {
                    httpResponse.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE,
                        "API key verification storage is unavailable.");
                    return;
                }
                if (caller != null) {
                    String tokenValue = authorization.substring("Bearer ".length());
                    int separator = tokenValue.indexOf('.', 9);
                    String keyId = separator > 9 ? tokenValue.substring(9, separator) : tokenValue;
                    ApiKeyRateLimiter.Decision decision = rateLimiter.acquire(keyId);
                    if (!decision.allowed()) {
                        httpResponse.setHeader("Retry-After", Long.toString(decision.retryAfterSeconds()));
                        httpResponse.sendError(429, "API key request limit exceeded.");
                        return;
                    }
                    request.setAttribute(CALLER, caller);
                    chain.doFilter(request, response);
                    return;
                }
            }
            httpResponse.setHeader("WWW-Authenticate", "Bearer");
            httpResponse.sendError(HttpServletResponse.SC_UNAUTHORIZED);
        }

        @Override public void destroy() {}
    }

    private static int configuredApiKeyRateLimit() {
        String configured = System.getenv("AXIOM_API_KEY_REQUESTS_PER_MINUTE");
        if (configured == null || configured.isBlank()) return 600;
        try {
            return Integer.parseInt(configured.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("AXIOM_API_KEY_REQUESTS_PER_MINUTE must be a positive integer.", e);
        }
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
            if (origin != null && !isAllowedAdminOrigin(req, origin, allowedOrigin)) {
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

    private static boolean isAllowedAdminOrigin(HttpServletRequest request, String origin, String configuredOrigin) {
        if (configuredOrigin != null && !configuredOrigin.isBlank() && configuredOrigin.equals(origin)) {
            return true;
        }
        String host = request.getHeader("Host");
        String forwardedProto = request.getHeader("X-Forwarded-Proto");
        String scheme = forwardedProto == null || forwardedProto.isBlank()
            ? request.getScheme() : forwardedProto.split(",")[0].trim();
        return host != null && origin.equals(scheme + "://" + host);
    }

    /** Same-origin browser console; the master token is held only in page memory. */
    private static final class AdminConsoleServlet extends HttpServlet {
        private static final String PAGE = """
            <!doctype html>
            <html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
            <title>Axiom Engine API 키 관리</title>
            <style>
            body{font:16px system-ui,sans-serif;max-width:760px;margin:32px auto;padding:0 16px;color:#222}
            input,button{font:inherit;padding:10px;margin:4px 0;max-width:100%}
            input{box-sizing:border-box;width:100%}button{cursor:pointer}
            .row{border:1px solid #ccc;border-radius:8px;padding:12px;margin:10px 0;overflow-wrap:anywhere}
            .muted{color:#666;font-size:14px}#status{white-space:pre-wrap;margin:12px 0}
            </style></head><body>
            <h1>Axiom Engine API 키 관리</h1>
            <p class="muted">관리자 토큰은 이 페이지가 열려 있는 동안에만 메모리에 보관돼. 페이지를 닫으면 사라져.</p>
            <label for="master">관리자 토큰 (AXIOM_API_TOKEN)</label>
            <input id="master" type="password" autocomplete="off" placeholder="관리자 토큰 입력">
            <button id="load">키 목록 불러오기</button>
            <hr><h2>새 키 발급</h2>
            <input id="name" maxlength="100" placeholder="클라이언트 이름 (예: gemini-agent)">
            <p><label><input id="eve" type="checkbox" style="width:auto"> 빌레 전용 (빌레 앱에 넣을 키. 다른 파일에는 접근할 수 없어)</label></p>
            <button id="create">API 키 발급</button>
            <div id="status" role="status"></div><section id="keys"></section>
            <script>
            (()=>{const $=id=>document.getElementById(id);let token="";
            const status=m=>$("status").textContent=m;
            async function api(path,options={}){token=$("master").value.trim();if(!token)throw Error("관리자 토큰을 입력해.");
              const r=await fetch(path,{...options,headers:{Authorization:"Bearer "+token,...(options.headers||{})}});
              if(!r.ok)throw Error("요청 실패: HTTP "+r.status+" "+r.statusText);
              return r.status===204?null:r.json();}
            function render(items){const root=$("keys");root.replaceChildren();
              for(const k of items){const d=document.createElement("div");d.className="row";
                const info=document.createElement("div");info.textContent=k.name+(k.scope==="eve"?" · 빌레 전용":"")+" · "+(k.active?"활성":"폐기됨")+" · 사용 "+k.usage_count+"회";
                const meta=document.createElement("div");meta.className="muted";meta.textContent="ID: "+k.id+" · 생성: "+k.created_at;
                d.append(info,meta);if(k.active){const b=document.createElement("button");b.textContent="이 키 폐기";
                  b.onclick=async()=>{if(!confirm(k.name+" 키를 폐기할까?"))return;try{await api("/admin/api-keys/"+encodeURIComponent(k.id),{method:"DELETE"});await load();}
                  catch(e){status(e.message);}};d.append(b);}root.append(d);}}
            async function load(){try{const data=await api("/admin/api-keys");render(data);status("키 목록을 불러왔어.");}
              catch(e){status(e.message);}}
            $("load").onclick=load;
            $("create").onclick=async()=>{try{const data=await api("/admin/api-keys",{method:"POST",headers:{"Content-Type":"application/json"},
                body:JSON.stringify({name:$("name").value.trim(),scope:$("eve").checked?"eve":"full"})});
                status("키 발급 완료. 토큰은 이번에만 표시돼. 안전한 곳에 복사해 보관해.");
                const box=document.createElement("div");box.className="row";const label=document.createElement("p");label.textContent="새 API 키 (다시 조회할 수 없음)";
                const value=document.createElement("textarea");value.readOnly=true;value.value=data.token;value.rows=3;value.style.width="100%";
                const copy=document.createElement("button");copy.textContent="토큰 복사";copy.onclick=()=>navigator.clipboard.writeText(data.token).then(()=>status("복사했어.")).catch(()=>status("자동 복사 실패. 토큰을 직접 복사해."));
                box.append(label,value,copy);$("keys").prepend(box);$("name").value="";await load();
                $("keys").prepend(box);
              }catch(e){status(e.message);}};
            })();
            </script></body></html>
            """;

        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
            response.setStatus(HttpServletResponse.SC_OK);
            response.setContentType("text/html; charset=utf-8");
            response.setHeader("Cache-Control", "no-store");
            response.setHeader("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'");
            response.setHeader("X-Content-Type-Options", "nosniff");
            response.setHeader("Referrer-Policy", "no-referrer");
            response.getWriter().write(PAGE);
        }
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
                    item.put("scope", key.scope());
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
                String scope = input == null ? null : input.path("scope").asText(null);
                Caller caller = Caller.fromRecord(scope, Caller.EVE.space());
                if (caller == null) throw new IllegalArgumentException("scope must be full or eve.");
                ApiKeyStore.IssuedKey issued = ApiKeyStore.create(name, caller);
                response.setStatus(HttpServletResponse.SC_CREATED);
                response.setContentType("application/json; charset=utf-8");
                response.setHeader("Cache-Control", "no-store");
                var result = JSON.createObjectNode();
                result.put("id", issued.id());
                result.put("name", issued.name());
                result.put("token", issued.token());
                result.put("created_at", issued.createdAt());
                result.put("scope", caller.scope());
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
