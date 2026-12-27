package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class EveAssistTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ObjectNode usage = JSON.createObjectNode();
    private final ArrayNode events = usage.putArray("events");
    private final ObjectNode book = JSON.createObjectNode();
    private final ArrayNode items = book.putArray("items");

    /** 2026-12-07 is a Monday. */
    private void use(String tool, String app, int day, int hour) {
        events.addObject().put("tool", tool).put("app", app).put("at",
            ZonedDateTime.of(2026, 12, day, hour, 10, 0, 0, ZoneId.of("Asia/Seoul")).toInstant().toEpochMilli());
    }

    private void memory(String id, String topic, String text) {
        items.addObject().put("id", id).put("topic", topic).put("text", text);
    }

    private JsonNode suggestions() { return EveAssist.routineSuggest(usage).path("suggestions"); }
    private JsonNode merges() { return EveAssist.memoryTidy(book).path("merges"); }

    @Test
    void suggestsAppUsedAtTheSameHourOnWeekdays() {
        for (int d = 7; d <= 11; d++) use("open_app", d % 2 == 0 ? "유튜브" : "유 튜브", d, 8);
        JsonNode s = suggestions();
        assertEquals(1, s.size());
        assertEquals("유 튜브", s.get(0).path("name").asText());
        assertTrue(s.get(0).path("reason").asText().startsWith("평일 오전 8시~오전 11시"), s.toString());
        assertFalse(s.get(0).has("packageName"));
    }

    @Test
    void ignoresFewDaysAndScatteredHours() {
        for (int d = 7; d <= 10; d++) use("open_app", "카톡", d, 8);
        for (int i = 0; i < 8; i++) use("open_app", "지도", 7 + i, i * 3);
        assertEquals(0, suggestions().size());
    }

    @Test
    void joinsHabitAcrossMidnight() {
        for (int d = 7; d <= 11; d++) use("open_app", "음악", d, d % 2 == 0 ? 0 : 23);
        // 23시 7·9·11일, 0시 8·10일 → 저녁으로는 7·9·11일 세 번뿐
        assertEquals(0, suggestions().size());
        for (int d = 14; d <= 17; d++) use("open_app", "음악", d, 23);
        assertTrue(suggestions().get(0).path("reason").asText().contains("밤 11시~새벽 2시"));
    }

    @Test
    void prefersScreenWorkAndFindsPackageFromFailures() {
        for (int d = 7; d <= 11; d++) use("open_app", "유튜브", d, 8);
        for (int d = 7; d <= 9; d++) use("operate_screen", "출석앱", d, d);
        usage.putArray("failures").addObject().put("app", "출석앱").put("pkg", "com.x.attend");
        JsonNode s = suggestions();
        assertEquals("출석앱", s.get(0).path("name").asText());
        assertEquals("com.x.attend", s.get(0).path("packageName").asText());
        assertEquals(2, s.size());
    }

    @Test
    void skipsAppsThatAlreadyHaveARoutineAndBadEvents() {
        for (int d = 7; d <= 11; d++) use("open_app", "유튜브", d, 8);
        events.addObject().put("tool", "run_routine").put("routine", "유튜브 이어보기").put("at", 1);
        events.addObject().put("tool", "open_app").putNull("app").put("at", 1);
        events.addObject().put("tool", "open_app").put("app", "x").put("at", "어제");
        events.addObject().put("tool", "open_app").put("app", "x").put("at", Long.MAX_VALUE);
        assertEquals(0, suggestions().size());
    }

    @Test
    void mergesSameAndContainedMemoriesKeepingTheDetailedOne() {
        memory("a", "prefs", "나는 아침에 커피를 마심");
        memory("b", "prefs", "나는 아침에 따뜻한 커피를 마심");
        memory("c", "habits", "매일 7시 기상");
        memory("d", "habits", "매일 7시에 기상");
        JsonNode m = merges();
        assertEquals(2, m.size());
        assertEquals("나는 아침에 따뜻한 커피를 마심", m.get(0).path("text").asText());
        assertEquals("[\"a\"]", m.get(0).path("removeIds").toString());
        assertTrue(m.get(0).path("reason").asText().contains("'나는 아침에 커피를 마심'"));
        assertEquals("[\"c\"]", m.get(1).path("removeIds").toString());
    }

    @Test
    void neverMergesDifferentFacts() {
        for (List<String> pair : List.of(
                List.of("엄마 생일은 3월 5일", "엄마 생일은 3월 6일"),
                List.of("아침에 매운 음식 먹음", "아침에 매운 음식 안 먹음"),
                List.of("아침에 매운 음식 좋아함", "엄마는 아침에 매운 음식 좋아함"),
                List.of("커피 좋아함", "커피 우유 좋아함"))) {
            items.removeAll();
            memory("a", "misc", pair.get(0));
            memory("b", "misc", pair.get(1));
            assertEquals(0, merges().size(), pair.toString());
        }
        items.removeAll();
        memory("a", "misc", "커피 좋아함");
        memory("b", "prefs", "커피 좋아함");
        assertEquals(0, merges().size());
    }

    @Test
    void rejectsBadInput() {
        assertThrows(IllegalArgumentException.class, () -> EveAssist.routineSuggest(JSON.createObjectNode()));
        assertThrows(IllegalArgumentException.class, () -> EveAssist.memoryTidy(JSON.createObjectNode().put("items", "x")));
        usage.put("timezone", "Mars/Base");
        assertThrows(IllegalArgumentException.class, this::suggestions);
    }

    @Test
    void firstPollAfterSubmitFindsTheResult() throws Exception {
        memory("a", "misc", "매일 7시 기상");
        memory("b", "misc", "매일 7시에 기상");
        JsonNode submitted = JSON.readTree(Main.callToolText("submit_batch",
            Map.of("tool_name", "memory_tidy", "arguments", JSON.convertValue(book, Map.class))));
        Map<String, Object> task = Map.of("task_id", submitted.path("task_id").asText());
        assertEquals("completed", JSON.readTree(Main.callToolText("get_task_status", task)).path("status").asText());
        JsonNode result = JSON.readTree(Main.callToolText("get_task_result", task));
        assertEquals("[\"a\"]", result.path("result").path("merges").get(0).path("removeIds").toString());
        Main.callToolText("acknowledge_task", task);
    }
}
