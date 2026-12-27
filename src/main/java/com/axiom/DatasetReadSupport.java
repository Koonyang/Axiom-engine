package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.nio.channels.FileChannel;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.function.Consumer;

final class DatasetReadSupport {
    private DatasetReadSupport() {}

    static ObjectNode readChunk(Path file, JsonNode arguments, ObjectMapper json,
                                Runnable cancellationCheck,
                                Consumer<List<String>> headerValidator) throws IOException {
        JsonNode offsetNode = arguments.get("offset");
        JsonNode limitNode = arguments.get("limit");
        if (offsetNode == null || !offsetNode.isIntegralNumber() || !offsetNode.canConvertToLong()
                || offsetNode.asLong() < 0) {
            throw new IllegalArgumentException("offset은 0 이상의 정수여야 합니다.");
        }
        if (limitNode == null || !limitNode.isIntegralNumber() || !limitNode.canConvertToInt()
                || limitNode.asInt() < 1 || limitNode.asInt() > 500) {
            throw new IllegalArgumentException("limit은 1~500 사이의 정수여야 합니다.");
        }
        long offset = offsetNode.asLong();
        int limit = limitNode.asInt();

        CSVFormat headerFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
        List<String> headers;
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
             CSVParser parser = headerFormat.parse(reader)) {
            headers = parser.getHeaderNames();
            headerValidator.accept(headers);
        }

        CsvPageIndexSupport.CsvPageIndexLookup indexLookup =
            CsvPageIndexSupport.getCsvPageIndex(file, cancellationCheck);
        CsvPageIndexSupport.CsvPageIndex index = indexLookup.index();
        long pageReadStarted = System.nanoTime();
        ArrayNode rows = json.createArrayNode();
        long returned = 0;
        if (offset < index.rowCount()) {
            long checkpointRow = (offset / CsvPageIndexSupport.PAGE_INDEX_STRIDE)
                * CsvPageIndexSupport.PAGE_INDEX_STRIDE;
            int checkpointIndex = Math.toIntExact(offset / CsvPageIndexSupport.PAGE_INDEX_STRIDE);
            long byteOffset = index.checkpoints().get(checkpointIndex);
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
                channel.position(byteOffset);
                Reader reader = new BufferedReader(Channels.newReader(
                    channel, StandardCharsets.UTF_8.newDecoder(), -1));
                try (CSVParser parser = CSVFormat.DEFAULT.parse(reader)) {
                    long rowIndex = checkpointRow;
                    for (CSVRecord record : parser) {
                        cancellationCheck.run();
                        if (rowIndex++ < offset) continue;
                        if (returned >= limit) break;
                        ArrayNode row = rows.addArray();
                        for (int i = 0; i < headers.size(); i++) {
                            row.add(i < record.size() ? record.get(i) : "");
                        }
                        returned++;
                    }
                }
            }
        }
        ObjectNode result = json.createObjectNode();
        result.put("success", true);
        result.set("columns", json.valueToTree(headers));
        result.set("rows", rows);
        result.put("offset", offset);
        result.put("returned", returned);
        result.put("next_offset", offset + returned);
        result.put("has_more", offset + returned < index.rowCount());
        result.put("total_rows", index.rowCount());
        result.put("page_index_stride", CsvPageIndexSupport.PAGE_INDEX_STRIDE);
        result.put("index_cache_hit", indexLookup.cacheHit());
        result.put("index_build_ms", indexLookup.buildNanos() / 1_000_000.0);
        result.put("page_read_ms", (System.nanoTime() - pageReadStarted) / 1_000_000.0);
        return result;
    }
}
