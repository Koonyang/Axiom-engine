package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.DateTimeException;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;

/**
 * Personal-assistant analysis for the Eve (빌레) Android app.
 * Everything is computed from the request alone: personal data is never written to disk or object storage.
 */
final class EveAssist {
    static final Set<String> TOOLS = Set.of("routine_suggest", "memory_tidy");

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String DEFAULT_ZONE = "Asia/Seoul";
    private static final int MAX_EVENTS = 20_000;
    private static final int MAX_ITEMS = 1_000;
    private static final int MAX_TEXT = 1_000;

    private EveAssist() {}

    static ObjectNode routineSchema() {
        ObjectNode s = JSON.createObjectNode().put("type", "object");
        ObjectNode p = s.putObject("properties");
        objects(p, "events", MAX_EVENTS, "사용 기록: at(epoch ms), tool, app, routine");
        objects(p, "failures", MAX_EVENTS, "실패 기록. app 이름과 pkg를 잇는 데만 사용");
        p.putObject("timezone").put("type", "string").put("default", DEFAULT_ZONE).put("description", "IANA 시간대");
        s.putArray("required").add("events");
        s.put("additionalProperties", false);
        return s;
    }

    static ObjectNode memorySchema() {
        ObjectNode s = JSON.createObjectNode().put("type", "object");
        objects(s.putObject("properties"), "items", MAX_ITEMS, "기억 목록: id, topic, text");
        s.putArray("required").add("items");
        s.put("additionalProperties", false);
        return s;
    }

    private static void objects(ObjectNode props, String name, int max, String description) {
        ObjectNode a = props.putObject(name).put("type", "array").put("maxItems", max).put("description", description);
        a.putObject("items").put("type", "object");
    }

    // ------------------------------------------------------------ routine_suggest

    private static final int MAX_SUGGESTIONS = 3;
    /** Days an app must be used around the same hour before it counts as a habit. */
    private static final int HABIT_DAYS = 5;
    /** Screen automation is slow, so recording it pays off sooner. */
    private static final int SCREEN_DAYS = 3;
    private static final int WINDOW_HOURS = 3;

    private static final class AppUse {
        final Map<String, Integer> names = new HashMap<>();
        final List<ZonedDateTime> times = new ArrayList<>();
        final Set<LocalDate> days = new HashSet<>();
        final Set<LocalDate> screenDays = new HashSet<>();
    }

    private record Habit(int startHour, int days, boolean weekdayOnly, boolean weekendOnly) {}
    private record Candidate(String name, String reason, String pkg, int score) {}

    static ObjectNode routineSuggest(JsonNode a) {
        JsonNode events = array(a, "events", MAX_EVENTS, true);
        JsonNode failures = array(a, "failures", MAX_EVENTS, false);
        ZoneId zone = zone(a);

        Map<String, AppUse> apps = new TreeMap<>();
        Set<String> routines = new HashSet<>();
        for (JsonNode e : events) {
            String routine = text(e, "routine");
            if (routine != null) routines.add(key(routine));
            String app = text(e, "app");
            JsonNode at = e.get("at");
            if (app == null || key(app).isEmpty() || at == null || !at.isIntegralNumber() || !at.canConvertToLong()) continue;
            ZonedDateTime time;
            try {
                time = Instant.ofEpochMilli(at.longValue()).atZone(zone);
            } catch (DateTimeException bad) {
                continue;
            }
            AppUse use = apps.computeIfAbsent(key(app), k -> new AppUse());
            use.names.merge(app, 1, Integer::sum);
            use.times.add(time);
            use.days.add(time.toLocalDate());
            if ("operate_screen".equals(text(e, "tool"))) use.screenDays.add(time.toLocalDate());
        }
        Map<String, String> packages = new HashMap<>();
        for (JsonNode f : failures) {
            String app = text(f, "app");
            String pkg = text(f, "pkg");
            if (app != null && pkg != null) packages.put(key(app), pkg);
        }

        List<Candidate> found = new ArrayList<>();
        apps.forEach((key, use) -> {
            if (routines.stream().anyMatch(r -> r.contains(key))) return;
            String name = use.names.entrySet().stream()
                .max(Map.Entry.<String, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
                .orElseThrow().getKey();
            if (use.screenDays.size() >= SCREEN_DAYS) {
                found.add(new Candidate(name, use.screenDays.size() + "일이나 화면 조작을 시켰어요. 녹화해 두면 더 빠르고 확실해요.",
                    packages.get(key), 100 + use.screenDays.size()));
                return;
            }
            Habit h = habit(use);
            if (h != null) {
                String when = (h.weekdayOnly() ? "평일 " : h.weekendOnly() ? "주말 " : "")
                    + hourLabel(h.startHour()) + "~" + hourLabel((h.startHour() + WINDOW_HOURS) % 24);
                found.add(new Candidate(name, when + "에 자주 써요(" + h.days() + "일). 여기서 늘 하는 일을 루틴으로 만들어 둘까요?",
                    packages.get(key), h.days()));
            }
        });
        found.sort(Comparator.comparingInt(Candidate::score).reversed().thenComparing(Candidate::name));

        ObjectNode result = JSON.createObjectNode();
        ArrayNode out = result.putArray("suggestions");
        for (Candidate c : found.subList(0, Math.min(MAX_SUGGESTIONS, found.size()))) {
            ObjectNode o = out.addObject().put("name", c.name());
            o.putArray("triggers").add(c.name());
            if (c.pkg() != null) o.put("packageName", c.pkg());
            o.put("reason", c.reason());
        }
        return result;
    }

    /** The busiest 3-hour window (wrapping midnight), if it holds at least half of the use on enough days. */
    private static Habit habit(AppUse use) {
        if (use.days.size() < HABIT_DAYS) return null;
        int[] perHour = new int[24];
        for (ZonedDateTime t : use.times) perHour[t.getHour()]++;
        int best = 0;
        int bestCount = -1;
        for (int h = 0; h < 24; h++) {
            int count = 0;
            for (int i = 0; i < WINDOW_HOURS; i++) count += perHour[(h + i) % 24];
            if (count > bestCount) { best = h; bestCount = count; }
        }
        // Several windows can hold the same uses; start at the first hour that was really used.
        while (perHour[best] == 0) best = (best + 1) % 24;
        if (bestCount * 2 < use.times.size()) return null;
        Set<LocalDate> days = new HashSet<>();
        for (ZonedDateTime t : use.times) {
            int offset = Math.floorMod(t.getHour() - best, 24);
            // Past midnight still belongs to the evening the window started in.
            if (offset < WINDOW_HOURS) days.add(t.getHour() < best ? t.toLocalDate().minusDays(1) : t.toLocalDate());
        }
        if (days.size() < HABIT_DAYS) return null;
        long weekend = days.stream().filter(d -> d.getDayOfWeek().compareTo(DayOfWeek.SATURDAY) >= 0).count();
        return new Habit(best, days.size(), weekend == 0, weekend == days.size());
    }

    private static String hourLabel(int h) {
        String part = h < 6 ? "새벽" : h < 12 ? "오전" : h < 18 ? "오후" : "밤";
        return part + " " + (h % 12 == 0 ? 12 : h % 12) + "시";
    }

    // ---------------------------------------------------------------- memory_tidy

    private static final int MAX_MERGES = 5;
    /** Shorter sentences are too vague to be swallowed by a longer one. */
    private static final int MIN_CONTAINED_WORDS = 3;
    /** Words that change who or whether; a sentence with one of these is a different fact. */
    private static final List<String> MEANING_CHANGERS = List.of(
        "안", "못", "않", "없", "아니", "아닌", "말고", "싫", "빼고", "제외", "예전", "이제", "전에", "만약",
        "엄마", "아빠", "어머니", "아버지", "부모", "형", "누나", "오빠", "언니", "동생", "아내", "남편",
        "여자친구", "남자친구", "여친", "남친", "친구", "아들", "딸", "할머니", "할아버지", "팀장", "사장", "선생");
    private static final List<String> PARTICLES = List.of(
        "에서는", "으로는", "이라고", "에서", "에게", "한테", "으로", "이랑", "은", "는", "이", "가", "을", "를", "의", "에", "로", "와", "과", "랑");

    private record Memory(int order, String id, String text, Set<String> words) {}

    static ObjectNode memoryTidy(JsonNode a) {
        JsonNode items = array(a, "items", MAX_ITEMS, true);
        Map<String, List<Memory>> byTopic = new LinkedHashMap<>();
        Set<String> ids = new HashSet<>();
        int order = 0;
        for (JsonNode i : items) {
            String id = text(i, "id");
            String topic = text(i, "topic");
            String text = text(i, "text");
            if (id == null || topic == null || text == null || !ids.add(id)) continue;
            if (text.length() > MAX_TEXT) throw new IllegalArgumentException("text는 " + MAX_TEXT + "자 이하여야 합니다.");
            Set<String> words = words(text);
            if (!words.isEmpty()) byTopic.computeIfAbsent(topic, k -> new ArrayList<>()).add(new Memory(order++, id, text, words));
        }

        ObjectNode result = JSON.createObjectNode();
        ArrayNode out = result.putArray("merges");
        for (Map.Entry<String, List<Memory>> topic : byTopic.entrySet()) {
            // The most detailed sentence survives; on a tie the later one does.
            List<Memory> left = new ArrayList<>(topic.getValue());
            left.sort(Comparator.comparingInt((Memory m) -> m.words().size()).thenComparingInt(Memory::order).reversed());
            while (!left.isEmpty() && out.size() < MAX_MERGES) {
                Memory keep = left.remove(0);
                List<Memory> gone = left.stream().filter(m -> covers(keep.words(), m.words())).toList();
                if (gone.isEmpty()) continue;
                left.removeAll(gone);
                ObjectNode o = out.addObject().put("text", keep.text()).put("topic", topic.getKey());
                ArrayNode remove = o.putArray("removeIds");
                gone.forEach(m -> remove.add(m.id()));
                o.put("reason", "겹치는 기억을 지워요: "
                    + String.join(", ", gone.stream().map(m -> "'" + m.text() + "'").toList()));
            }
        }
        return result;
    }

    /** True when nothing in the short sentence would be lost by keeping only the long one. */
    private static boolean covers(Set<String> longer, Set<String> shorter) {
        if (!longer.containsAll(shorter)) return false;
        if (longer.size() == shorter.size()) return true;
        if (shorter.size() < MIN_CONTAINED_WORDS) return false;
        return longer.stream().filter(w -> !shorter.contains(w))
            .noneMatch(w -> MEANING_CHANGERS.stream().anyMatch(w::startsWith) || w.contains("않") || w.contains("없"));
    }

    private static Set<String> words(String text) {
        Set<String> out = new LinkedHashSet<>();
        for (String raw : text.toLowerCase(Locale.ROOT).split("[\\s,.!?~\"'()]+")) {
            String w = raw;
            for (String p : PARTICLES) {
                if (w.length() >= p.length() + 2 && w.endsWith(p)) { w = w.substring(0, w.length() - p.length()); break; }
            }
            if (!w.isEmpty()) out.add(w);
        }
        return out;
    }

    // --------------------------------------------------------------------- input

    private static JsonNode array(JsonNode a, String name, int max, boolean required) {
        JsonNode v = a.get(name);
        if (v == null || v.isNull()) {
            if (required) throw new IllegalArgumentException("필수 배열 누락: " + name);
            return JSON.createArrayNode();
        }
        if (!v.isArray()) throw new IllegalArgumentException(name + "는 배열이어야 합니다.");
        if (v.size() > max) throw new IllegalArgumentException(name + "는 최대 " + max + "개까지 지원합니다.");
        return v;
    }

    private static ZoneId zone(JsonNode a) {
        String name = text(a, "timezone");
        try {
            return ZoneId.of(name == null ? DEFAULT_ZONE : name);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("알 수 없는 timezone입니다.");
        }
    }

    private static String text(JsonNode n, String name) {
        JsonNode v = n.get(name);
        return v == null || !v.isTextual() || v.asText().isBlank() ? null : v.asText().trim();
    }

    private static String key(String s) {
        return s.replaceAll("\\s+", "").toLowerCase(Locale.ROOT);
    }
}
