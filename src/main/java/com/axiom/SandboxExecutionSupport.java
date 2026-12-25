package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CancellationException;

final class SandboxExecutionSupport {
    private SandboxExecutionSupport() {}

    static ObjectNode execute(JsonNode arguments, ObjectMapper json) throws Exception {
        if (!"true".equalsIgnoreCase(System.getenv("AXIOM_SANDBOX_ENABLED"))) {
            throw new UnsupportedOperationException("코드 실행은 기본 비활성화 상태입니다. 별도 Sandbox Worker를 구성하고 AXIOM_SANDBOX_ENABLED=true로 명시적으로 활성화하세요.");
        }
        String language = requiredText(arguments, "language");
        if (!"java".equalsIgnoreCase(language)) throw new IllegalArgumentException("현재 지원 언어는 java뿐입니다.");
        String code = requiredText(arguments, "code");
        if (code.getBytes(StandardCharsets.UTF_8).length > 65536)
            throw new IllegalArgumentException("코드는 UTF-8 기준 64 KiB 이하만 허용됩니다.");
        int timeout = arguments.path("timeout_seconds").asInt(10);
        if (timeout < 1 || timeout > 30)
            throw new IllegalArgumentException("timeout_seconds는 1~30 사이여야 합니다.");

        String workerUrl = System.getenv("AXIOM_SANDBOX_WORKER_URL");
        String workerToken = System.getenv("AXIOM_SANDBOX_WORKER_TOKEN");
        if (workerUrl == null || workerUrl.isBlank() || workerToken == null || workerToken.length() < 32) {
            throw new IllegalStateException("Sandbox Worker URL과 32자 이상의 인증 토큰을 설정해야 합니다.");
        }
        URI endpoint;
        try {
            endpoint = URI.create(workerUrl).resolve("/execute");
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Sandbox Worker URL이 유효하지 않습니다.", e);
        }
        String scheme = endpoint.getScheme();
        boolean localHttp = "http".equalsIgnoreCase(scheme)
            && ("localhost".equalsIgnoreCase(endpoint.getHost()) || "127.0.0.1".equals(endpoint.getHost()));
        if (!"https".equalsIgnoreCase(scheme) && !localHttp) {
            throw new IllegalArgumentException("Sandbox Worker는 HTTPS 주소여야 합니다. 로컬 테스트만 HTTP를 허용합니다.");
        }
        ObjectNode payload = json.createObjectNode();
        payload.put("language", language);
        payload.put("code", code);
        payload.put("timeout_seconds", timeout);
        return sendSandboxRequest(endpoint, workerToken, payload, timeout, json);
    }

    static ObjectNode sendSandboxRequest(URI endpoint, String workerToken, ObjectNode payload,
                                         int timeout, ObjectMapper json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(endpoint)
            .timeout(Duration.ofSeconds(timeout + 8L))
            .header("Authorization", "Bearer " + workerToken)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(payload)))
            .build();
        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).build();
        HttpResponse<InputStream> response;
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        } catch (java.net.http.HttpTimeoutException e) {
            throw new IllegalStateException("Sandbox Worker 요청 시간이 초과되었습니다.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Sandbox Worker 요청이 취소되었습니다.");
        } catch (IOException e) {
            throw new IllegalStateException("Sandbox Worker에 연결할 수 없습니다.", e);
        }
        try (InputStream body = response.body()) {
            byte[] bytes = body.readNBytes(1_048_577);
            if (bytes.length > 1_048_576) throw new IllegalStateException("Sandbox Worker 응답이 허용 크기를 초과했습니다.");
            if (response.statusCode() != 200) throw new IllegalStateException("Sandbox Worker 오류 (HTTP " + response.statusCode() + ").");
            JsonNode result = json.readTree(bytes);
            if (result == null || !result.isObject()) throw new IllegalStateException("Sandbox Worker 응답 형식이 올바르지 않습니다.");
            return (ObjectNode) result;
        }
    }

    private static String requiredText(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || value.isNull() || !value.isValueNode() || value.asText().isBlank()) {
            throw new IllegalArgumentException("필수 문자열 누락: " + key);
        }
        return value.asText();
    }
}
