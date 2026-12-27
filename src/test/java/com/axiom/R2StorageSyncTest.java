package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class R2StorageSyncTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void storageSyncIsOptionalWhenNoCredentialsAreConfigured() throws Exception {
        Path root = Files.createTempDirectory("axiom-r2-disabled-");
        Path input = Files.createDirectories(root.resolve("input"));
        Path output = Files.createDirectories(root.resolve("output"));
        assertDoesNotThrow(() -> R2StorageSync.restore(input, output));
        assertDoesNotThrow(() -> R2StorageSync.persistToolResult(
            "upload_dataset", JSON.createObjectNode(), input, output));
    }

    /** Serves objects from memory, two listing pages, and records how many downloads overlap. */
    private static final class FakeS3 implements S3Client {
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        String failKey = "";

        @Override public String serviceName() { return "s3"; }
        @Override public void close() { }

        @Override
        public ListObjectsV2Response listObjectsV2(ListObjectsV2Request request) {
            boolean first = request.continuationToken() == null;
            List<S3Object> objects = IntStream.range(first ? 0 : 20, first ? 20 : 40)
                .mapToObj(i -> S3Object.builder().key("output/f" + i + ".csv").size(3L).build()).toList();
            return ListObjectsV2Response.builder().contents(objects).isTruncated(first)
                .nextContinuationToken(first ? "next" : null).build();
        }

        @Override
        public <T> T getObject(GetObjectRequest request, ResponseTransformer<GetObjectResponse, T> transformer) {
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            try {
                Thread.sleep(20);
                if (request.key().equals(failKey)) throw new IllegalStateException("storage down");
                return transformer.transform(GetObjectResponse.builder().build(),
                    AbortableInputStream.create(new ByteArrayInputStream("a\n1".getBytes())));
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            } finally {
                active.decrementAndGet();
            }
        }
    }

    @Test
    void restoresAllPagesInParallelWithoutLeftovers() throws Exception {
        Path root = Files.createTempDirectory("axiom-r2-restore-");
        FakeS3 s3 = new FakeS3();
        R2StorageSync.RestoreStats stats = R2StorageSync.restorePrefix(s3, "b", root, "output/");
        assertEquals(40, stats.files());
        assertEquals(120, stats.bytes());
        assertTrue(s3.peak.get() > 1, "downloads should overlap");
        try (var files = Files.list(root)) {
            assertEquals(40, files.filter(f -> f.getFileName().toString().endsWith(".csv")).count());
        }
        assertEquals("a\n1", Files.readString(root.resolve("f39.csv")));
    }

    @Test
    void failedDownloadStillFailsRestore() throws Exception {
        FakeS3 s3 = new FakeS3();
        s3.failKey = "output/f7.csv";
        Path root = Files.createTempDirectory("axiom-r2-fail-");
        assertThrows(IllegalStateException.class, () -> R2StorageSync.restorePrefix(s3, "b", root, "output/"));
    }
}
