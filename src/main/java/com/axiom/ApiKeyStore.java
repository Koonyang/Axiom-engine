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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/** Durable API-key registry stored in the configured S3-compatible bucket. */
final class ApiKeyStore {
    private static final Logger LOGGER = Logger.getLogger(ApiKeyStore.class.getName());
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String PREFIX = "control/api-keys/";
    private static final SecureRandom RANDOM = new SecureRandom();
    /** A key revoked by another process stays usable for at most this long. Revoking here takes effect at once. */
    private static final long CACHE_TTL_MS = 60_000;
    private static final long USAGE_FLUSH_SECONDS = 5;
    private static final AuthCache CACHE = new AuthCache(CACHE_TTL_MS, System::currentTimeMillis);
    private static final AtomicBoolean FLUSH_SCHEDULED = new AtomicBoolean();
    private static final ScheduledExecutorService FLUSHER = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "axiom-key-usage");
        thread.setDaemon(true);
        return thread;
    });

    private ApiKeyStore() {}

    record IssuedKey(String id, String name, String token, String createdAt) {}
    record KeyInfo(String id, String name, String createdAt, boolean active,
                   long usageCount, String lastUsedAt, String scope) {}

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

    static IssuedKey create(String name, Caller caller) throws Exception {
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
        record.put("scope", caller.scope());
        if (caller.isEve()) record.put("space", caller.space());
        try (S3Client s3 = client()) {
            s3.putObject(PutObjectRequest.builder().bucket(bucket()).key(key(id))
                .contentType("application/json").build(),
                RequestBody.fromBytes(JSON.writeValueAsBytes(record)));
        }
        return new IssuedKey(id, name.trim(), token, createdAt);
    }

    /** Null when the token is not a valid key. */
    static Caller authenticate(String token) throws Exception {
        if (token == null || !token.startsWith("axm_live_")) return null;
        int dot = token.indexOf('.', 9);
        if (dot < 0) return null;
        String id = token.substring(9, dot);
        if (!id.matches("[a-f0-9]{32}") || dot == token.length() - 1) return null;
        requireConfigured();
        String tokenHash = hash(token);
        Caller caller = CACHE.authenticate(id, tokenHash, () -> verify(id, tokenHash));
        if (caller != null) scheduleUsageFlush();
        return caller;
    }

    private static Caller verify(String id, String tokenHash) throws Exception {
        try (S3Client s3 = client()) {
            ObjectNode record = read(s3, id);
            if (record == null || !record.path("active").asBoolean(false)) return null;
            boolean matches = MessageDigest.isEqual(record.path("token_hash").asText("").getBytes(StandardCharsets.US_ASCII),
                tokenHash.getBytes(StandardCharsets.US_ASCII));
            return matches ? Caller.fromRecord(record.path("scope").asText(null), record.path("space").asText(null)) : null;
        }
    }

    private static void scheduleUsageFlush() {
        if (FLUSH_SCHEDULED.compareAndSet(false, true)) {
            FLUSHER.schedule(ApiKeyStore::flushUsage, USAGE_FLUSH_SECONDS, TimeUnit.SECONDS);
        }
    }

    /** Usage counts are statistics only, so a storage failure keeps them for the next flush instead of failing calls. */
    private static void flushUsage() {
        FLUSH_SCHEDULED.set(false);
        for (Map.Entry<String, Long> used : CACHE.drainUsage().entrySet()) {
            String id = used.getKey();
            synchronized (CACHE.lock(id)) {
                try (S3Client s3 = client()) {
                    ObjectNode record = read(s3, id);
                    if (record == null) continue;
                    record.put("usage_count", record.path("usage_count").asLong(0) + used.getValue());
                    record.put("last_used_at", Instant.now().toString());
                    write(s3, id, record);
                } catch (Exception e) {
                    CACHE.restoreUsage(id, used.getValue());
                    LOGGER.warning(() -> "API key usage update failed: " + e.getClass().getSimpleName());
                }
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
        synchronized (CACHE.lock(id)) {
            CACHE.evict(id);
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
            r.path("usage_count").asLong(), r.path("last_used_at").asText(""),
            r.path("scope").asText(Caller.FULL_SCOPE));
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
