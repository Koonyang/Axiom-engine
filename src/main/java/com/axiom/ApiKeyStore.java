package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Durable API-key registry stored in the configured S3-compatible bucket. */
final class ApiKeyStore {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String PREFIX = "control/api-keys/";
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Map<String, Object> LOCKS = new ConcurrentHashMap<>();

    private ApiKeyStore() {}

    record IssuedKey(String id, String name, String token, String createdAt) {}
    record KeyInfo(String id, String name, String createdAt, boolean active,
                   long usageCount, String lastUsedAt) {}

    static boolean configured() {
        return System.getenv("AXIOM_S3_ENDPOINT") != null
            && !System.getenv("AXIOM_S3_ENDPOINT").isBlank()
            && System.getenv("AXIOM_S3_BUCKET") != null
            && !System.getenv("AXIOM_S3_BUCKET").isBlank()
            && System.getenv("AXIOM_S3_ACCESS_KEY") != null
            && !System.getenv("AXIOM_S3_ACCESS_KEY").isBlank()
            && System.getenv("AXIOM_S3_SECRET_KEY") != null
            && !System.getenv("AXIOM_S3_SECRET_KEY").isBlank();
    }

    static IssuedKey create(String name) throws Exception {
        requireConfigured();
        if (name == null || name.isBlank() || name.length() > 80) {
            throw new IllegalArgumentException("name은 1~80자여야 합니다.");
        }
        String id = UUID.randomUUID().toString().replace("-", "");
        byte[] secretBytes = new byte[32];
        RANDOM.nextBytes(secretBytes);
        String secret = Base64.getUrlEncoder().withoutPadding().encodeToString(secretBytes);
        String token = "axm_live_" + id + "." + secret;
        String createdAt = Instant.now().toString();
        ObjectNode record = JSON.createObjectNode();
        record.put("id", id);
        record.put("name", name.trim());
        record.put("token_hash", hash(token));
        record.put("created_at", createdAt);
        record.put("active", true);
        record.put("usage_count", 0);
        try (S3Client s3 = client()) {
            s3.putObject(PutObjectRequest.builder().bucket(bucket()).key(key(id))
                .contentType("application/json").build(),
                RequestBody.fromBytes(JSON.writeValueAsBytes(record)));
        }
        return new IssuedKey(id, name.trim(), token, createdAt);
    }

    static boolean authenticate(String token) throws Exception {
        if (token == null || !token.startsWith("axm_live_")) return false;
        int dot = token.indexOf('.', 9);
        if (dot < 0) return false;
        String id = token.substring(9, dot);
        if (!id.matches("[a-f0-9]{32}") || dot == token.length() - 1) return false;
        requireConfigured();
        ObjectNode record;
        try (S3Client s3 = client()) {
            record = read(s3, id);
        } catch (NoSuchKeyException e) {
            return false;
        }
        if (record == null || !record.path("active").asBoolean(false)) return false;
        byte[] expected = record.path("token_hash").asText("").getBytes(StandardCharsets.US_ASCII);
        byte[] supplied = hash(token).getBytes(StandardCharsets.US_ASCII);
        if (!MessageDigest.isEqual(expected, supplied)) return false;
        return recordUsage(id);
    }

    private static boolean recordUsage(String id) throws Exception {
        synchronized (LOCKS.computeIfAbsent(id, ignored -> new Object())) {
            try (S3Client s3 = client()) {
                ObjectNode record = read(s3, id);
                if (record == null || !record.path("active").asBoolean(false)) return false;
                record.put("usage_count", record.path("usage_count").asLong(0) + 1);
                record.put("last_used_at", Instant.now().toString());
                write(s3, id, record);
                return true;
            }
        }
    }

    static List<KeyInfo> list() throws Exception {
        requireConfigured();
        List<KeyInfo> result = new ArrayList<>();
        try (S3Client s3 = client()) {
            String continuation = null;
            do {
                ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                    .bucket(bucket()).prefix(PREFIX).maxKeys(1000);
                if (continuation != null) request.continuationToken(continuation);
                ListObjectsV2Response page = s3.listObjectsV2(request.build());
                for (S3Object object : page.contents()) {
                    String objectKey = object.key();
                    if (!objectKey.endsWith(".json")) continue;
                    String id = objectKey.substring(PREFIX.length(), objectKey.length() - ".json".length());
                    if (!id.matches("[a-f0-9]{32}")) continue;
                    ObjectNode record = read(s3, id);
                    if (record != null) result.add(info(record));
                }
                continuation = page.isTruncated() ? page.nextContinuationToken() : null;
            } while (continuation != null);
        }
        result.sort(Comparator.comparing(KeyInfo::createdAt).reversed());
        return result;
    }

    static boolean revoke(String id) throws Exception {
        requireConfigured();
        if (id == null || !id.matches("[a-f0-9]{32}")) return false;
        synchronized (LOCKS.computeIfAbsent(id, ignored -> new Object())) {
            try (S3Client s3 = client()) {
                ObjectNode record = read(s3, id);
                if (record == null) return false;
                record.put("active", false);
                record.put("revoked_at", Instant.now().toString());
                write(s3, id, record);
                return true;
            }
        }
    }

    private static KeyInfo info(JsonNode r) {
        return new KeyInfo(r.path("id").asText(), r.path("name").asText(),
            r.path("created_at").asText(), r.path("active").asBoolean(),
            r.path("usage_count").asLong(), r.path("last_used_at").asText(""));
    }

    private static ObjectNode read(S3Client s3, String id) throws Exception {
        try {
            byte[] bytes = s3.getObject(GetObjectRequest.builder().bucket(bucket()).key(key(id)).build(),
                ResponseTransformer.toBytes()).asByteArray();
            return (ObjectNode) JSON.readTree(bytes);
        } catch (NoSuchKeyException e) {
            return null;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) return null;
            throw e;
        }
    }

    private static void write(S3Client s3, String id, ObjectNode record) throws Exception {
        s3.putObject(PutObjectRequest.builder().bucket(bucket()).key(key(id))
            .contentType("application/json").build(),
            RequestBody.fromBytes(JSON.writeValueAsBytes(record)));
    }

    private static String hash(String token) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
            .digest(token.getBytes(StandardCharsets.UTF_8)));
    }

    private static String key(String id) { return PREFIX + id + ".json"; }
    private static String bucket() { return System.getenv("AXIOM_S3_BUCKET"); }

    private static void requireConfigured() {
        if (!configured()) throw new IllegalStateException("API 키 저장소가 설정되지 않았습니다. Tigris S3 환경 변수를 확인하세요.");
    }

    private static S3Client client() {
        return S3Client.builder()
            .endpointOverride(URI.create(System.getenv("AXIOM_S3_ENDPOINT")))
            .region(Region.of(System.getenv().getOrDefault("AXIOM_S3_REGION", "auto")))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                System.getenv("AXIOM_S3_ACCESS_KEY"), System.getenv("AXIOM_S3_SECRET_KEY"))))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .build();
    }
}
