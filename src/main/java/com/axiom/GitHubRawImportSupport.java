package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;

final class GitHubRawImportSupport {
    @FunctionalInterface
    interface DatasetUploader {
        ObjectNode upload(JsonNode arguments) throws IOException;
    }

    private GitHubRawImportSupport() {}

    static ObjectNode importDataset(JsonNode a, ObjectMapper json, long maxCsvBytes,
                                    DatasetUploader uploader) throws IOException {
        String name = requiredText(a, "file");
        String rawUrl = requiredText(a, "url");
        if (!name.toLowerCase(Locale.ROOT).endsWith(".csv") || name.contains("/") || name.contains("\\\\")
                || name.equals(".") || name.equals("..")) {
            throw new IllegalArgumentException("파일명은 경로 없는 .csv 파일명이어야 합니다.");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("유효하지 않은 URL입니다.", e);
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())
                || !"raw.githubusercontent.com".equalsIgnoreCase(uri.getHost())
                || uri.getUserInfo() != null || uri.getPort() != -1
                || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("보안을 위해 https://raw.githubusercontent.com/ 의 공개 파일 URL만 허용합니다.");
        }

        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
        HttpRequest request = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(60))
            .header("Accept", "text/csv, text/plain, application/octet-stream")
            .GET().build();
        HttpResponse<InputStream> response;
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("GitHub 파일 다운로드가 중단되었습니다.");
        }
        try (InputStream body = response.body()) {
            if (response.statusCode() != 200) {
                throw new IOException("GitHub Raw 다운로드 실패: HTTP " + response.statusCode()
                    + " (리디렉션은 허용되지 않습니다.)");
            }
            long declared = response.headers().firstValueAsLong("Content-Length").orElse(-1L);
            if (declared > maxCsvBytes) {
                throw new IllegalArgumentException("CSV 파일은 25 MiB 이하여야 합니다.");
            }
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(
                declared > 0 ? (int) Math.min(declared, maxCsvBytes) : 8192);
            byte[] buffer = new byte[8192];
            int count;
            while ((count = body.read(buffer)) != -1) {
                if (bytes.size() + count > maxCsvBytes) {
                    throw new IllegalArgumentException("CSV 파일은 25 MiB 이하여야 합니다.");
                }
                bytes.write(buffer, 0, count);
            }
            if (bytes.size() == 0) throw new IllegalArgumentException("다운로드한 파일이 비어 있습니다.");
            String content;
            try {
                content = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
            } catch (CharacterCodingException e) {
                throw new IllegalArgumentException("CSV는 UTF-8 인코딩이어야 합니다.", e);
            }
            ObjectNode uploadArgs = json.createObjectNode().put("file", name).put("content", content);
            ObjectNode result = uploader.upload(uploadArgs);
            result.put("source_url", uri.toString());
            result.put("source", "github_raw");
            return result;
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
