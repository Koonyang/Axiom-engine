package com.axiom;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.*;

import java.io.IOException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.nio.file.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.logging.Logger;

/**
 * Optional durable CSV storage backed by an S3-compatible object store such as Cloudflare R2.
 * The local data/input and data/output directories remain the working cache.
 */
final class R2StorageSync {
    private static final Logger LOGGER = Logger.getLogger(R2StorageSync.class.getName());
    private static final long MAX_OBJECT_BYTES = 25L * 1024 * 1024;
    private static final int RESTORE_THREADS = 16;
    private static final List<String> REQUIRED = List.of(
        "AXIOM_S3_ENDPOINT", "AXIOM_S3_BUCKET", "AXIOM_S3_ACCESS_KEY", "AXIOM_S3_SECRET_KEY"
    );

    private R2StorageSync() { }

    static void restore(Path input, Path output) throws IOException {
        if (!configured()) return;
        try (S3Client s3 = client()) {
            RestoreStats inputStats = restorePrefix(s3, required("AXIOM_S3_BUCKET"), input, "input/");
            RestoreStats outputStats = restorePrefix(s3, required("AXIOM_S3_BUCKET"), output, "output/");
            LOGGER.info(() -> "Axiom storage restore complete: input_files=" + inputStats.files()
                + ", input_bytes=" + inputStats.bytes()
                + ", output_files=" + outputStats.files()
                + ", output_bytes=" + outputStats.bytes());
        } catch (RuntimeException e) {
            throw new IOException("외부 CSV 저장소에서 파일을 복구하지 못했습니다: " + safe(e), e);
        }
    }

    static void persistToolResult(String toolName, JsonNode result, Path input, Path output) throws IOException {
        if (!configured()) return;
        try (S3Client s3 = client()) {
            if ("delete_output_dataset".equals(toolName)) {
                String filename = result.path("deleted").asText("");
                if (filename.startsWith("data/output/")) {
                    String key = "output/" + safeFilename(filename.substring("data/output/".length()));
                    s3.deleteObject(DeleteObjectRequest.builder()
                        .bucket(required("AXIOM_S3_BUCKET")).key(key).build());
                    LOGGER.info(() -> "Axiom storage delete complete: key=" + key);
                }
                return;
            }
            if ("delete_dataset".equals(toolName)) {
                String filename = result.path("deleted").asText("");
                if (!filename.isBlank()) {
                    String key = "input/" + safeFilename(filename);
                    s3.deleteObject(DeleteObjectRequest.builder()
                        .bucket(required("AXIOM_S3_BUCKET")).key(key).build());
                    LOGGER.info(() -> "Axiom storage delete complete: key=" + key);
                }
                return;
            }
            if ("upload_dataset".equals(toolName) || "import_dataset_from_url".equals(toolName)) {
                String filename = result.path("file").asText("");
                if (!filename.isBlank()) upload(s3, input.resolve(safeFilename(filename)), "input/" + filename);
                return;
            }
            if ("benchmark_dataset".equals(toolName)) {
                // benchmark_dataset normally deletes temporary outputs; when retention is enabled,
                // it exposes the retained artifact under sort_output_file rather than output_file.
                String retainedOutput = result.path("sort_output_file").asText("");
                if (!retainedOutput.isBlank()) uploadOutput(s3, retainedOutput, output);
                return;
            }
            String outputFile = result.path("output_file").asText("");
            if (!outputFile.isBlank()) {
                Path file = Path.of(outputFile).toAbsolutePath().normalize();
                Path outputRoot = output.toAbsolutePath().normalize();
                if (!file.startsWith(outputRoot) || !file.getParent().equals(outputRoot)) {
                    throw new IOException("외부 저장소에 동기화할 출력 경로가 허용 범위를 벗어났습니다.");
                }
                upload(s3, file, "output/" + file.getFileName());
            }
        } catch (RuntimeException e) {
            throw new IOException("외부 CSV 저장소 동기화에 실패했습니다: " + safe(e), e);
        }
    }


    private static final ObjectMapper JSON = new ObjectMapper();

    /**
     * Read-only inventory of local output cache and durable object-store output.
     * No object contents are downloaded and no files are modified.
     */
    static ObjectNode inspectOutputStorage(Path output) throws IOException {
        ObjectNode result = JSON.createObjectNode();
        ObjectNode local = result.putObject("local");
        ArrayNode localFiles = local.putArray("files");
        long localCount = 0;
        long localBytes = 0;
        if (Files.isDirectory(output)) {
            try (var paths = Files.list(output)) {
                for (Path path : paths.filter(Files::isRegularFile).toList()) {
                    long size = Files.size(path);
                    localCount++;
                    localBytes += size;
                    if (localFiles.size() < 100) {
                        ObjectNode item = localFiles.addObject();
                        item.put("name", path.getFileName().toString());
                        item.put("bytes", size);
                        item.put("last_modified", Files.getLastModifiedTime(path).toInstant().toString());
                    }
                }
            }
        }
        local.put("file_count", localCount);
        local.put("total_bytes", localBytes);
        local.put("listed_files", localFiles.size());
        local.put("truncated", localCount > localFiles.size());

        ObjectNode remote = result.putObject("tigris");
        ArrayNode remoteFiles = remote.putArray("files");
        if (!configured()) {
            remote.put("configured", false);
            remote.put("file_count", 0);
            remote.put("total_bytes", 0);
            remote.put("listed_files", 0);
            remote.put("truncated", false);
            return result;
        }
        remote.put("configured", true);
        try (S3Client s3 = client()) {
            String token = null;
            long count = 0;
            long bytes = 0;
            do {
                ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                    .bucket(required("AXIOM_S3_BUCKET")).prefix("output/").maxKeys(1000);
                if (token != null) request.continuationToken(token);
                ListObjectsV2Response page = s3.listObjectsV2(request.build());
                for (S3Object object : page.contents()) {
                    String key = object.key();
                    String filename = key.substring("output/".length());
                    if (filename.isBlank() || filename.contains("/")) continue;
                    count++;
                    bytes += object.size();
                    if (remoteFiles.size() < 100) {
                        ObjectNode item = remoteFiles.addObject();
                        item.put("name", filename);
                        item.put("bytes", object.size());
                        if (object.lastModified() != null)
                            item.put("last_modified", object.lastModified().toString());
                    }
                }
                token = page.isTruncated() ? page.nextContinuationToken() : null;
            } while (token != null);
            remote.put("file_count", count);
            remote.put("total_bytes", bytes);
            remote.put("listed_files", remoteFiles.size());
            remote.put("truncated", count > remoteFiles.size());
        } catch (RuntimeException e) {
            throw new IOException("Tigris 출력 파일 목록을 조회하지 못했습니다: " + safe(e), e);
        }
        return result;
    }


    /**
     * Read-only cleanup preview. Tigris object timestamps are authoritative because
     * restored local files receive new local modification times after each restart.
     */
    static ObjectNode previewOutputCleanup(Path output, int olderThanDays) throws IOException {
        if (olderThanDays < 1 || olderThanDays > 3650)
            throw new IllegalArgumentException("older_than_days는 1~3650 사이여야 합니다.");
        ObjectNode result = JSON.createObjectNode();
        result.put("success", true);
        result.put("preview_only", true);
        result.put("older_than_days", olderThanDays);
        Instant cutoff = Instant.now().minus(Duration.ofDays(olderThanDays));
        result.put("cutoff", cutoff.toString());

        Map<String, Long> localFiles = new HashMap<>();
        if (Files.isDirectory(output)) {
            try (var paths = Files.list(output)) {
                for (Path path : paths.filter(Files::isRegularFile).toList())
                    localFiles.put(path.getFileName().toString(), Files.size(path));
            }
        }

        ArrayNode candidates = result.putArray("candidates");
        if (!configured()) {
            result.put("storage_configured", false);
            result.put("candidate_count", 0);
            result.put("tigris_reclaimable_bytes", 0);
            result.put("local_reclaimable_bytes", 0);
            result.put("note", "Tigris가 설정되지 않아 삭제 후보를 계산하지 않았습니다.");
            return result;
        }
        result.put("storage_configured", true);
        long candidateCount = 0;
        long remoteBytes = 0;
        long localBytes = 0;
        try (S3Client s3 = client()) {
            String token = null;
            do {
                ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                    .bucket(required("AXIOM_S3_BUCKET")).prefix("output/").maxKeys(1000);
                if (token != null) request.continuationToken(token);
                ListObjectsV2Response page = s3.listObjectsV2(request.build());
                for (S3Object object : page.contents()) {
                    String key = object.key();
                    String filename = key.substring("output/".length());
                    if (filename.isBlank() || filename.contains("/")) continue;
                    Instant modified = object.lastModified() == null ? null : object.lastModified();
                    if (modified == null || !modified.isBefore(cutoff)) continue;
                    candidateCount++;
                    remoteBytes += object.size();
                    Long localSize = localFiles.get(filename);
                    if (localSize != null) localBytes += localSize;
                    if (candidates.size() < 500) {
                        ObjectNode item = candidates.addObject();
                        item.put("name", filename);
                        item.put("tigris_bytes", object.size());
                        item.put("tigris_last_modified", modified.toString());
                        item.put("local_present", localSize != null);
                        if (localSize != null) item.put("local_bytes", localSize);
                    }
                }
                token = page.isTruncated() ? page.nextContinuationToken() : null;
            } while (token != null);
        } catch (RuntimeException e) {
            throw new IOException("Tigris 삭제 후보를 조회하지 못했습니다: " + safe(e), e);
        }
        result.put("candidate_count", candidateCount);
        result.put("listed_candidates", candidates.size());
        result.put("truncated", candidateCount > candidates.size());
        result.put("tigris_reclaimable_bytes", remoteBytes);
        result.put("local_reclaimable_bytes", localBytes);
        result.put("deletion_performed", false);
        return result;
    }

    private static void uploadOutput(S3Client s3, String outputFile, Path output) throws IOException {
        Path file = Path.of(outputFile).toAbsolutePath().normalize();
        Path outputRoot = output.toAbsolutePath().normalize();
        if (!file.startsWith(outputRoot) || !file.getParent().equals(outputRoot)) {
            throw new IOException("외부 저장소에 동기화할 출력 경로가 허용 범위를 벗어났습니다.");
        }
        upload(s3, file, "output/" + file.getFileName());
    }

    record RestoreStats(long files, long bytes) { }

    /** Startup blocks on this, so objects are fetched in parallel. */
    static RestoreStats restorePrefix(S3Client s3, String bucket, Path root, String prefix) throws IOException {
        Files.createDirectories(root);
        ExecutorService pool = Executors.newFixedThreadPool(RESTORE_THREADS, task -> {
            Thread thread = new Thread(task, "axiom-restore");
            thread.setDaemon(true);
            return thread;
        });
        try {
            List<Future<Long>> downloads = new ArrayList<>();
            String token = null;
            do {
                ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                    .bucket(bucket).prefix(prefix).maxKeys(1000);
                if (token != null) request.continuationToken(token);
                ListObjectsV2Response page = s3.listObjectsV2(request.build());
                for (S3Object object : page.contents()) {
                    String filename = object.key().substring(prefix.length());
                    if (filename.isBlank() || filename.contains("/") || filename.equals(".") || filename.equals("..")) continue;
                    if (object.size() > MAX_OBJECT_BYTES) {
                        throw new IOException("저장된 CSV가 25 MiB 제한을 초과했습니다: " + filename);
                    }
                    downloads.add(pool.submit(() -> restoreObject(s3, bucket, root, object.key(), filename)));
                }
                token = page.isTruncated() ? page.nextContinuationToken() : null;
            } while (token != null);
            long bytes = 0;
            for (Future<Long> download : downloads) bytes += download.get();
            return new RestoreStats(downloads.size(), bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("저장소 복구가 중단되었습니다.", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            if (e.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IOException("저장소 복구에 실패했습니다.", e.getCause());
        } finally {
            pool.shutdownNow();
        }
    }

    private static long restoreObject(S3Client s3, String bucket, Path root, String key, String filename) throws IOException {
        Path target = root.resolve(filename).normalize();
        if (!target.getParent().equals(root.toAbsolutePath().normalize())
                && !target.getParent().equals(root.normalize())) {
            throw new IOException("잘못된 외부 저장소 객체 경로입니다: " + key);
        }
        Path temp = Files.createTempFile(root, ".r2-restore-", ".tmp");
        try {
            Files.deleteIfExists(temp);
            s3.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build(),
                ResponseTransformer.toFile(temp));
            long restoredSize = Files.size(temp);
            try {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            return restoredSize;
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static void upload(S3Client s3, Path file, String key) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("동기화할 CSV 파일을 찾을 수 없습니다: " + file.getFileName());
        long size = Files.size(file);
        if (size > MAX_OBJECT_BYTES) throw new IOException("동기화할 CSV가 25 MiB 제한을 초과했습니다.");
        s3.putObject(PutObjectRequest.builder()
            .bucket(required("AXIOM_S3_BUCKET"))
            .key(key)
            .contentType("text/csv; charset=utf-8")
            .build(), RequestBody.fromFile(file));
        LOGGER.info(() -> "Axiom storage upload complete: key=" + key + ", bytes=" + size);
    }

    private static S3Client client() {
        return S3Client.builder()
            .endpointOverride(URI.create(required("AXIOM_S3_ENDPOINT")))
            .region(Region.of(System.getenv().getOrDefault("AXIOM_S3_REGION", "auto")))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                required("AXIOM_S3_ACCESS_KEY"), required("AXIOM_S3_SECRET_KEY"))))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
            .build();
    }

    private static boolean configured() {
        long present = REQUIRED.stream().filter(k -> {
            String value = System.getenv(k);
            return value != null && !value.isBlank();
        }).count();
        if (present == 0) return false;
        if (present != REQUIRED.size()) {
            throw new IllegalStateException("외부 저장소 설정이 불완전합니다. AXIOM_S3_ENDPOINT, AXIOM_S3_BUCKET, AXIOM_S3_ACCESS_KEY, AXIOM_S3_SECRET_KEY를 모두 설정해야 합니다.");
        }
        return true;
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalStateException("필수 환경 변수가 없습니다: " + key);
        return value;
    }

    private static String safeFilename(String filename) {
        if (filename.contains("/") || filename.contains("\\") || filename.equals(".") || filename.equals(".."))
            throw new IllegalArgumentException("잘못된 CSV 파일명입니다.");
        return filename;
    }

    private static String safe(Exception e) {
        String message = e.getMessage();
        return message == null ? e.getClass().getSimpleName() : message.replaceAll("[\\r\\n]+", " ");
    }

}
