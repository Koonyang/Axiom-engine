package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.IOException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/**
 * Keeps the latest backups of one space in object storage. Content is encrypted by the client and opaque here:
 * it is never parsed, logged, or written to local disk.
 */
final class VaultSupport {
    static final int MAX_BYTES = 5 * 1024 * 1024;
    static final int KEEP = 7;

    record Item(String id, long bytes) {}

    interface Store {
        void put(String space, String id, byte[] content) throws IOException;
        List<Item> list(String space) throws IOException;
        /** Null when there is no such object. */
        byte[] get(String space, String id) throws IOException;
        void delete(String space, String id) throws IOException;
    }

    private static final Logger LOGGER = Logger.getLogger(VaultSupport.class.getName());
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern ID = Pattern.compile("[0-9]{8}T[0-9]{9}Z-[0-9a-f]{32}");
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmssSSS'Z'").withZone(ZoneOffset.UTC);

    private final Store store;
    private final Clock clock;

    VaultSupport(Store store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    static ObjectNode putSchema() {
        ObjectNode s = object();
        ((ObjectNode) s.get("properties")).putObject("content").put("type", "string").put("description", "암호화된 백업(base64, 원본 최대 5 MiB)");
        s.putArray("required").add("content");
        return s;
    }

    static ObjectNode getSchema() {
        ObjectNode s = object();
        ((ObjectNode) s.get("properties")).putObject("id").put("type", "string");
        s.putArray("required").add("id");
        return s;
    }

    static ObjectNode deleteSchema() {
        ObjectNode s = object();
        ObjectNode p = (ObjectNode) s.get("properties");
        p.putObject("id").put("type", "string").put("description", "지울 백업 하나");
        p.putObject("all").put("type", "boolean").put("description", "true이면 전부 삭제. id와 함께 쓸 수 없음");
        return s;
    }

    static ObjectNode listSchema() { return object(); }

    private static ObjectNode object() {
        ObjectNode s = JSON.createObjectNode().put("type", "object");
        s.putObject("properties");
        s.put("additionalProperties", false);
        return s;
    }

    synchronized ObjectNode call(String tool, JsonNode a, String space) throws IOException {
        return switch (tool) {
            case "vault_put" -> put(a, space);
            case "vault_list" -> list(space);
            case "vault_get" -> get(a, space);
            case "vault_delete" -> delete(a, space);
            default -> throw new IllegalArgumentException("Unknown tool: " + tool);
        };
    }

    private ObjectNode put(JsonNode a, String space) throws IOException {
        JsonNode value = a.get("content");
        if (value == null || !value.isTextual() || value.asText().isEmpty())
            throw new IllegalArgumentException("필수 문자열 누락: content");
        String encoded = value.asText();
        if (encoded.length() > (MAX_BYTES + 2) / 3 * 4) throw tooLarge();
        byte[] content;
        try {
            content = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("content는 base64여야 합니다.");
        }
        if (content.length > MAX_BYTES) throw tooLarge();
        String id = STAMP.format(clock.instant()) + "-" + UUID.randomUUID().toString().replace("-", "");
        store.put(space, id, content);
        LOGGER.info(() -> "Vault backup stored: bytes=" + content.length);
        prune(space, id);
        return JSON.createObjectNode().put("id", id).put("sha256", sha256(content))
            .put("bytes", content.length).put("created_at", createdAt(id));
    }

    /** The new backup is already safe, so a failed cleanup must not report the backup as failed. */
    private void prune(String space, String justStored) {
        try {
            List<Item> old = newestFirst(space).stream().filter(i -> !i.id().equals(justStored)).skip(KEEP - 1).toList();
            for (Item item : old) store.delete(space, item.id());
        } catch (IOException e) {
            LOGGER.warning("Vault cleanup failed; it will be retried on the next backup.");
        }
    }

    private ObjectNode list(String space) throws IOException {
        ObjectNode result = JSON.createObjectNode();
        ArrayNode backups = result.putArray("backups");
        for (Item i : newestFirst(space))
            backups.addObject().put("id", i.id()).put("bytes", i.bytes()).put("created_at", createdAt(i.id()));
        return result;
    }

    private ObjectNode get(JsonNode a, String space) throws IOException {
        String id = id(a);
        byte[] content = store.get(space, id);
        if (content == null) throw new IllegalArgumentException("백업을 찾을 수 없습니다.");
        return JSON.createObjectNode().put("id", id).put("sha256", sha256(content))
            .put("content", Base64.getEncoder().encodeToString(content));
    }

    private ObjectNode delete(JsonNode a, String space) throws IOException {
        boolean all = a.path("all").asBoolean(false);
        if (all == a.hasNonNull("id")) throw new IllegalArgumentException("id 또는 all=true 중 하나만 지정하세요.");
        List<Item> targets = newestFirst(space);
        if (!all) {
            String id = id(a);
            targets = targets.stream().filter(i -> i.id().equals(id)).toList();
        }
        for (Item item : targets) store.delete(space, item.id());
        return JSON.createObjectNode().put("deleted", targets.size());
    }

    /** Ids start with a fixed-width UTC timestamp, so text order is time order. */
    private List<Item> newestFirst(String space) throws IOException {
        return store.list(space).stream().filter(i -> ID.matcher(i.id()).matches())
            .sorted(Comparator.comparing(Item::id).reversed()).toList();
    }

    private static String id(JsonNode a) {
        String id = a.path("id").asText("");
        if (!ID.matcher(id).matches()) throw new IllegalArgumentException("잘못된 백업 id입니다.");
        return id;
    }

    private static String createdAt(String id) {
        return STAMP.parse(id.substring(0, id.indexOf('-')), Instant::from).toString();
    }

    private static IllegalArgumentException tooLarge() {
        return new IllegalArgumentException("백업은 최대 5 MiB까지 지원합니다.");
    }

    private static String sha256(byte[] content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Fails when storage is not configured: local disk is wiped on restart, so it must not pass for a backup. */
    static final class S3Store implements Store {
        private static final String PREFIX = "vault/";

        @Override
        public void put(String space, String id, byte[] content) throws IOException {
            run(s3 -> s3.putObject(PutObjectRequest.builder().bucket(bucket()).key(key(space, id))
                .contentType("application/octet-stream").build(), RequestBody.fromBytes(content)));
        }

        @Override
        public List<Item> list(String space) throws IOException {
            return run(s3 -> {
                String prefix = PREFIX + space + "/";
                List<Item> items = new ArrayList<>();
                for (ListObjectsV2Response page : s3.listObjectsV2Paginator(
                        ListObjectsV2Request.builder().bucket(bucket()).prefix(prefix).build()))
                    for (S3Object o : page.contents()) items.add(new Item(o.key().substring(prefix.length()), o.size()));
                return items;
            });
        }

        @Override
        public byte[] get(String space, String id) throws IOException {
            return run(s3 -> {
                try {
                    return s3.getObject(GetObjectRequest.builder().bucket(bucket()).key(key(space, id)).build(),
                        ResponseTransformer.toBytes()).asByteArray();
                } catch (S3Exception e) {
                    if (e.statusCode() == 404) return null;
                    throw e;
                }
            });
        }

        @Override
        public void delete(String space, String id) throws IOException {
            run(s3 -> s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket()).key(key(space, id)).build()));
        }

        private static <T> T run(java.util.function.Function<S3Client, T> action) throws IOException {
            if (!R2StorageSync.configured()) throw new IOException("백업 저장소가 설정되지 않았습니다.");
            try (S3Client s3 = R2StorageSync.client()) {
                return action.apply(s3);
            } catch (RuntimeException e) {
                LOGGER.warning(() -> "Vault storage call failed: " + e.getClass().getSimpleName());
                throw new IOException("백업 저장소에 연결하지 못했습니다.", e);
            }
        }

        private static String bucket() { return System.getenv("AXIOM_S3_BUCKET"); }
        private static String key(String space, String id) { return PREFIX + space + "/" + id; }
    }
}
