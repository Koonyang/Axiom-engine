package com.axiom;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;

/** Builds the MCP tool catalogue and its input schemas. */
final class ToolSchemas {
    private static final ObjectMapper JSON = new ObjectMapper();

static ObjectNode toolsList() {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode tools = root.putArray("tools");
        addTool(tools, "calculate", "기본 수학 연산", schema("operation", "string", "a", "number", "b", "number"));
        addTool(tools, "matrix_operation", "행렬 곱셈", schema("matrix_a", "array", "matrix_b", "array"));
        addTool(tools, "upload_dataset", "CSV 텍스트를 서버 입력 폴더에 업로드", schema("file", "string", "content", "string"));
        addTool(tools, "import_dataset_from_url", "공개 GitHub Raw URL에서 CSV를 서버로 직접 가져오기 (최대 25 MiB)", schema("file", "string", "url", "string"));
        addTool(tools, "delete_dataset", "서버 입력 폴더의 CSV 파일 삭제", schema("file", "string"));
        addTool(tools, "delete_output_dataset", "data/output 폴더의 처리 결과 CSV 파일 삭제", schema("file", "string"));
        addTool(tools, "inspect_output_storage", "로컬 출력 폴더와 Tigris 출력 객체의 파일 수·총용량·파일별 수정 시각을 읽기 전용으로 조회", schema());
        addTool(tools, "preview_output_cleanup", "기본 30일 기준으로 Tigris 원본 수정 시각상 오래된 출력 파일과 회수 가능 용량을 미리 조회. older_than_days로 기준 변경 가능 (읽기 전용, 실제 삭제 없음)", cleanupPreviewSchema());
        addTool(tools, "analyze_dataset", "CSV 데이터 요약 통계", schema("file", "string"));
        addTool(tools, "benchmark_dataset", "서버 내부 합성 CSV 성능·정확성 검증 (5/20/25 MiB, wide_columns로 최대 256열)", benchmarkSchema());
        addTool(tools, "group_dataset", "CSV 그룹 집계. response_format=compact은 columns와 배열형 rows로 반환하며 decimal_places로 숫자 결과를 반올림합니다. include_profile=true로 요청하면 파일 읽기, CSV 파싱, 행 처리, 숫자 변환, 집계, 결과 구성, 파일 쓰기 시간을 profile_ms로 반환합니다. 기본값 false.", groupSchema());
        addTool(tools, "read_dataset_chunk", "입력 CSV 또는 data/output의 처리 결과 CSV를 지정한 구간만 페이지 단위로 읽기", schema("file", "string", "offset", "integer", "limit", "integer"));
        addTool(tools, "sort_dataset", "CSV를 지정한 열 기준으로 정렬해 새 파일로 저장. sort_chunk_memory_budget_bytes로 외부 정렬 청크 예산(1~32MiB)을 선택할 수 있습니다.", sortSchema());
        addTool(tools, "filter_dataset", "CSV 행 필터링. file 필수, conditions(최대 20개), condition_logic(and/or), include_preview, preview_limit, response_format(json/csv)를 지원합니다. 조건 value는 문자열입니다.", filterSchema());
        addTool(tools, "pipeline_dataset", "CSV 필터 → 그룹 집계 → 정렬을 한 번에 수행하고 최종 결과만 저장. 그룹 집계 파이프라인은 include_profile=true일 때 profile_ms에 파일 읽기, CSV 파싱, 행 처리, 숫자 변환, 집계, 결과 구성, 정렬, 파일 쓰기 시간을 반환합니다. 기본값 false.", pipelineSchema());
        addTool(tools, "transform_file", "CSV 열 선택·제거·이름 변경 후 새 파일 생성", transformSchema());
        addTool(tools, "add_column_dataset", "기존 숫자 열에 상수를 더하거나 빼거나 곱하거나 나눠 새 열을 생성", schema("file", "string", "new_column", "string", "source_column", "string", "operation", "string", "value", "number"));
        addTool(tools, "routine_suggest", "사용 기록에서 자주 쓰는 앱·시간대를 찾아 루틴 후보 최대 3개 제안. 입력을 저장하지 않음", EveAssist.routineSchema());
        addTool(tools, "memory_tidy", "같은 주제에서 내용이 겹치는 기억을 찾아 정리안 최대 5개 제안. 입력을 저장하지 않음", EveAssist.memorySchema());
        addTool(tools, "vault_put", "빌레 전용 키: 암호화된 백업 저장(최근 7개 유지)", VaultSupport.putSchema());
        addTool(tools, "vault_list", "빌레 전용 키: 백업 목록(최신순)", VaultSupport.listSchema());
        addTool(tools, "vault_get", "빌레 전용 키: 백업 하나 받기", VaultSupport.getSchema());
        addTool(tools, "vault_delete", "빌레 전용 키: 백업 하나(id) 또는 전부(all) 삭제", VaultSupport.deleteSchema());
        addTool(tools, "execute_code", "별도 인증 Sandbox Worker에서 격리 Java 코드 실행 (기본 비활성화)", schema("language", "string", "code", "string", "timeout_seconds", "integer"));
        ObjectNode batchSchema = JSON.createObjectNode();
        batchSchema.put("type", "object");
        ObjectNode batchProps = batchSchema.putObject("properties");
        batchProps.putObject("tool_name").put("type", "string").put("description", "실행할 도구 이름");
        batchProps.putObject("arguments").put("type", "object").put("description", "실행할 도구의 인자");
        ArrayNode batchRequired = batchSchema.putArray("required");
        batchRequired.add("tool_name");
        batchRequired.add("arguments");
        batchSchema.put("additionalProperties", false);
        addTool(tools, "submit_batch", "지원 도구를 백그라운드에서 비동기 실행", batchSchema);
        addTool(tools, "get_task_status", "작업 상태 조회", schema("task_id", "string"));
        addTool(tools, "get_task_result", "작업 결과 조회 (회수 확인 전까지 재조회 가능)", schema("task_id", "string"));
        addTool(tools, "acknowledge_task", "결과를 회수한 작업 기록 삭제", schema("task_id", "string"));
        addTool(tools, "cancel_task", "백그라운드 작업 취소 요청. 이미 완료된 작업은 already_completed 상태를 반환", schema("task_id", "string"));
        return root;
    }

private static ObjectNode schema(String... pairs) {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode props = s.putObject("properties");
        for (int i = 0; i < pairs.length; i += 2) props.putObject(pairs[i]).put("type", pairs[i + 1]);
        ArrayNode req = s.putArray("required");
        for (int i = 0; i < pairs.length; i += 2) req.add(pairs[i]);
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode cleanupPreviewSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode properties = s.putObject("properties");
        properties.putObject("older_than_days").put("type", "integer")
            .put("minimum", 1).put("maximum", 3650).put("default", 30)
            .put("description", "생략하면 30일을 사용합니다. 지정하면 해당 일수보다 오래된 Tigris 출력 객체만 삭제 후보로 표시합니다. 실제 삭제는 하지 않습니다.");
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode benchmarkSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("size_mib").put("type", "integer")
            .set("enum", JSON.valueToTree(List.of(5, 20, 25)));
        p.putObject("wide_columns").put("type", "integer").put("minimum", 0).put("maximum", 252)
            .put("description", "추가 열 수. 기본 0, 최대 252 (기본 4열 포함 총 256열).");
        p.putObject("sort_chunk_memory_budget_bytes").put("type", "integer").put("minimum", 1048576).put("maximum", 33554432)
            .put("description", "외부 정렬 청크 메모리 예산(바이트). 기본 8MiB, 실험 범위 1~32MiB.");
        p.putObject("retain_sort_output").put("type", "boolean")
            .put("description", "true이면 정렬 결과 CSV를 data/output에 보존하고 sort_output_file 경로를 반환합니다. 기본 false.");
        s.putArray("required").add("size_mib");
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode sortSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        p.putObject("column").put("type", "string");
        p.putObject("sort_type").put("type", "string").set("enum", JSON.valueToTree(List.of("text", "numeric")));
        p.putObject("order").put("type", "string").set("enum", JSON.valueToTree(List.of("asc", "desc")));
        p.putObject("sort_chunk_memory_budget_bytes").put("type", "integer").put("minimum", 1048576).put("maximum", 33554432);
        s.putArray("required").add("file").add("column").add("sort_type").add("order");
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode groupSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode props = s.putObject("properties");
        props.putObject("file").put("type", "string");
        props.putObject("group_column").put("type", "string");
        props.putObject("numeric_column").put("type", "string");
        props.putObject("operation").put("type", "string");
        ObjectNode aggregations = props.putObject("aggregations");
        aggregations.put("type", "array");
        aggregations.put("minItems", 1);
        aggregations.put("maxItems", 10);
        ObjectNode item = aggregations.putObject("items");
        item.put("type", "object");
        ObjectNode itemProps = item.putObject("properties");
        itemProps.putObject("operation").put("type", "string");
        itemProps.putObject("numeric_column").put("type", "string");
        ArrayNode itemRequired = item.putArray("required");
        itemRequired.add("operation");
        item.put("additionalProperties", false);
        props.putObject("response_format").put("type", "string")
            .set("enum", JSON.valueToTree(List.of("json", "compact")));
        props.putObject("decimal_places").put("type", "integer").put("minimum", 0).put("maximum", 12);
        props.putObject("include_profile").put("type", "boolean").put("default", false);
        ArrayNode required = s.putArray("required");
        required.add("file");
        required.add("group_column");
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode filterSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        p.putObject("column").put("type", "string");
        p.putObject("operator").put("type", "string");
        p.putObject("value").put("type", "string");
        ObjectNode conditions = p.putObject("conditions");
        conditions.put("type", "array");
        conditions.put("minItems", 1);
        conditions.put("maxItems", 20);
        ObjectNode item = conditions.putObject("items");
        item.put("type", "object");
        ObjectNode ip = item.putObject("properties");
        ip.putObject("column").put("type", "string");
        ip.putObject("operator").put("type", "string");
        ip.putObject("value").put("type", "string");
        ArrayNode ir = item.putArray("required");
        ir.add("column"); ir.add("operator"); ir.add("value");
        item.put("additionalProperties", false);
        p.putObject("condition_logic").put("type", "string").set("enum", JSON.valueToTree(List.of("and", "or")));
        p.putObject("include_preview").put("type", "boolean");
        p.putObject("preview_limit").put("type", "integer").put("minimum", 0).put("maximum", 20);
        p.putObject("response_format").put("type", "string").set("enum", JSON.valueToTree(List.of("json", "csv")));
        ArrayNode required = s.putArray("required");
        required.add("file");
        s.put("additionalProperties", false);
        return s;
    }

private static void addTool(ArrayNode arr, String name, String desc, ObjectNode schema) {
        ObjectNode t = arr.addObject();
        t.put("name", name);
        t.put("description", desc);
        t.set("inputSchema", schema);
    }

private static ObjectNode pipelineSchema() {
        ObjectNode s = JSON.createObjectNode();
        s.put("type", "object");
        ObjectNode p = s.putObject("properties");
        p.putObject("file").put("type", "string");
        ObjectNode filters = p.putObject("filters");
        filters.put("type", "array");
        filters.put("maxItems", 20);
        ObjectNode condition = filters.putObject("items");
        condition.put("type", "object");
        ObjectNode cp = condition.putObject("properties");
        cp.putObject("column").put("type", "string");
        cp.putObject("operator").put("type", "string");
        cp.putObject("value").put("type", "string");
        ArrayNode cr = condition.putArray("required");
        cr.add("column"); cr.add("operator"); cr.add("value");
        condition.put("additionalProperties", false);
        p.putObject("condition_logic").put("type", "string")
            .set("enum", JSON.valueToTree(List.of("and", "or")));
        ObjectNode group = p.putObject("group");
        group.put("type", "object");
        ObjectNode gp = group.putObject("properties");
        gp.putObject("group_column").put("type", "string");
        ObjectNode aggs = gp.putObject("aggregations");
        aggs.put("type", "array");
        aggs.put("minItems", 1); aggs.put("maxItems", 10);
        ObjectNode agg = aggs.putObject("items");
        agg.put("type", "object");
        ObjectNode ap = agg.putObject("properties");
        ap.putObject("operation").put("type", "string");
        ap.putObject("numeric_column").put("type", "string");
        ArrayNode ar = agg.putArray("required"); ar.add("operation");
        agg.put("additionalProperties", false);
        gp.putObject("decimal_places").put("type", "integer").put("minimum", 0).put("maximum", 12);
        p.putObject("include_profile").put("type", "boolean").put("default", false);
        ArrayNode groupRequired = group.putArray("required");
        groupRequired.add("group_column"); groupRequired.add("aggregations");
        group.put("additionalProperties", false);
        ObjectNode sort = p.putObject("sort");
        sort.put("type", "object");
        ObjectNode sp = sort.putObject("properties");
        sp.putObject("column").put("type", "string");
        sp.putObject("sort_type").put("type", "string").set("enum", JSON.valueToTree(List.of("text", "numeric")));
        sp.putObject("order").put("type", "string").set("enum", JSON.valueToTree(List.of("asc", "desc")));
        ArrayNode sr = sort.putArray("required"); sr.add("column"); sr.add("sort_type"); sr.add("order");
        sort.put("additionalProperties", false);
        ArrayNode required = s.putArray("required"); required.add("file");
        s.put("additionalProperties", false);
        return s;
    }

private static ObjectNode transformSchema() {
        ObjectNode schema = JSON.createObjectNode();
        schema.put("type", "object");
        ObjectNode properties = schema.putObject("properties");
        properties.putObject("file").put("type", "string");
        properties.putObject("output").put("type", "string");
        ObjectNode select = properties.putObject("select_columns");
        select.put("type", "array");
        select.putObject("items").put("type", "string");
        ObjectNode drop = properties.putObject("drop_columns");
        drop.put("type", "array");
        drop.putObject("items").put("type", "string");
        ObjectNode rename = properties.putObject("rename_columns");
        rename.put("type", "object");
        rename.putObject("additionalProperties").put("type", "string");
        ArrayNode required = schema.putArray("required");
        required.add("file");
        required.add("output");
        schema.put("additionalProperties", false);
        return schema;
    }
}
