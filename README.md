# Axiom Engine (starter)

공식 MCP Java SDK 기반의 Java 연산 서버입니다.

## 포함 기능
- 공식 MCP Java SDK 2.2.1: STDIO 및 Streamable HTTP 전송
- Streamable HTTP 세션·프로토콜 협상·JSON-RPC 디스패치·입력 스키마 검증은 SDK가 처리
- 기본 수학 연산 및 행렬 곱셈
- RFC 4180 형식의 CSV 숫자 열 요약 통계, 페이지 단위 조회, 행 필터링, 그룹별 집계 (파일 25 MiB, 열 256개 제한, 그룹 최대 1000개)
- CSV 열 선택·제거·이름 변경을 지원하는 데이터 변환
- 비동기 계산 작업 등록·조회·취소 및 결과 회수 확인 (실행 2개, 대기 32개, 작업 기록 100개 제한)
- 결과는 회수 확인 전까지 재조회 가능하며, 미회수 완료 작업은 임시 보관 후 자동 만료
- 임의 코드 실행은 보안 검증 전까지 비활성화

## 요구 환경
- JDK 21 이상
- 최초 빌드 시 인터넷 연결(Gradle 의존성 다운로드)
- Gradle 8.7 이상

## 빌드 및 실행
프로젝트 폴더에서 실행합니다.

~~~bash
gradle clean test jar
java -jar build/libs/axiom-engine-0.1.0.jar
~~~

이 프로젝트는 런타임 의존성을 포함하는 fat JAR를 생성합니다. 서버는 STDIO를 사용하므로 stdout에는 MCP JSON-RPC 메시지만 출력합니다. 종료는 Ctrl+C입니다.

## Claude Code 연결 예시
~~~bash
claude mcp add --transport stdio axiom -- java -jar "/absolute/path/axiom-engine/build/libs/axiom-engine-0.1.0.jar"
~~~

Claude Code에서 `/mcp` 명령으로 연결을 확인합니다.

## 데이터 파일
분석할 CSV는 `data/input/`에 넣고 파일명만 도구에 전달합니다. 결과 파일은 `data/output/`에 생성됩니다.

## 영속 CSV 저장소 (선택)

Render Free의 로컬 파일은 재시작·재배포 시 사라집니다. 이를 보완하려면 Tigris, Cloudflare R2 등 S3 호환 객체 저장소를 연결하세요. 저장소 설정이 없으면 기존 로컬 임시 저장 방식으로 동작합니다.

다음 환경 변수를 모두 설정하면 서버 시작 시 `input/` 및 `output/` 객체를 로컬 작업 디렉터리로 복구하고, CSV 업로드·삭제 및 데이터 처리 결과를 객체 저장소에 동기화합니다.

- `AXIOM_S3_ENDPOINT`: S3 호환 endpoint (Tigris 예: `https://t3.storage.dev`)
- `AXIOM_S3_BUCKET`: 버킷 이름
- `AXIOM_S3_ACCESS_KEY`: Access Key ID
- `AXIOM_S3_SECRET_KEY`: Secret Access Key
- `AXIOM_S3_REGION`: 선택값, 기본값 `auto`

네 변수 중 일부만 설정하면 서버 시작 또는 도구 실행이 오류로 중단됩니다. 키는 Git에 저장하지 말고 Render 환경 변수에만 등록하세요. 저장소 자격 증명은 해당 버킷의 객체 읽기·쓰기·삭제 권한으로 제한하세요. 객체는 버킷의 `input/` 및 `output/` prefix 아래에 저장되며, 서버 시작 시 해당 prefix의 객체를 복구합니다. 업로드, 생성된 CSV 출력, 입력 파일 삭제가 객체 저장소에 동기화됩니다. 각 CSV 객체는 25 MiB 이하로 제한됩니다. 작업 큐와 비동기 작업 결과는 여전히 메모리 전용이며 영속화되지 않습니다.

## MCP 도구
- `calculate`: add, subtract, multiply, divide, power, modulo
- `matrix_operation`: 최대 128×128 행렬 곱셈
- `upload_dataset`: CSV 텍스트를 서버 입력 폴더에 업로드
- `import_dataset_from_url`: 공개 `https://raw.githubusercontent.com/` CSV를 서버에서 직접 다운로드. 필수 인자는 `file`(저장할 `.csv` 파일명)과 `url`(GitHub Raw URL)
- `analyze_dataset`: CSV 숫자 열 요약 통계. JSON 통계와 함께 요약 CSV를 `data/output/`에 생성하고 행·열 메타데이터 반환
- `group_dataset`: 지정한 열을 기준으로 count, sum, mean, min, max 집계 (그룹 최대 1000개). 기본 `response_format=json`은 기존 객체형 `groups`를 반환. `response_format=compact`는 열 이름을 한 번만 담은 `columns`와 배열형 `rows`로 반환해 응답을 축약. `decimal_places`(0~12)를 지정하면 집계 숫자를 반올림하며, 같은 반올림값을 결과 CSV에도 저장. 반환된 `output_file`은 `read_dataset_chunk` 및 후속 처리에 재사용 가능
- `read_dataset_chunk`: CSV를 offset/limit으로 페이지 단위 조회 (한 번에 최대 500행)
- `sort_dataset`: 입력 CSV 또는 처리 결과 CSV를 지정한 열 기준으로 정렬 (text/numeric, asc/desc; 원본 유지). 출력 파일과 행·열 메타데이터 반환
- `benchmark_dataset`: 서버 내부 합성 데이터로 5/20/25 MiB 처리 성능을 측정. `wide_columns`(0~252)로 최대 256열 데이터의 메모리 정렬 전환도 검증
- `filter_dataset`: 아래 입력 스키마와 예시 참고. 숫자 비교값도 `value`에 문자열로 전달
- `transform_file`: 입력 CSV 또는 처리 결과 CSV에서 `select_columns`(열 선택), `drop_columns`(열 제거), `rename_columns`(열 이름 변경)를 조합해 새 CSV 생성. 선택/제거는 동시에 사용할 수 없으며, 원본은 보존하고 결과 행·열 메타데이터 반환
- `add_column_dataset`: 입력 CSV 또는 처리 결과 CSV의 숫자 열에 상수를 더하기/빼기/곱하기/나누기해 새 열을 추가한 CSV 생성. 기존 열은 보존하고 숫자가 아닌 값, 중복 열 이름, 0 나누기, 비유한 결과는 오류 처리
- `routine_suggest`, `memory_tidy`: 안드로이드 비서 빌레(EVE)용. 사용 기록에서 루틴 후보를, 기억 목록에서 겹치는 문장을 찾아 제안. 입력은 파일이나 객체 저장소에 남기지 않음
- `vault_put`, `vault_list`, `vault_get`, `vault_delete`: 빌레 전용 키로만 쓰는 암호화 백업 보관함. 객체 저장소 설정 필요. 키 종류별 권한은 `docs/MCP_TOOL_CATALOG.md` 참고
- `submit_batch`: 지원 도구(calculate, matrix_operation, analyze_dataset, group_dataset, read_dataset_chunk, sort_dataset, filter_dataset, transform_file, add_column_dataset, routine_suggest, memory_tidy)를 백그라운드에서 비동기 실행. `tool_name`과 `arguments`를 전달
- `get_task_status`, `get_task_result`, `acknowledge_task`, `cancel_task`
- `get_task_result`는 같은 결과를 여러 번 반환합니다. AI가 결과를 가져간 뒤 `acknowledge_task`를 호출하면 작업 기록이 즉시 삭제됩니다. 회수 확인을 놓친 완료 작업은 최대 30분의 임시 보관 후 정리됩니다.
- `execute_code`: 별도 인증 Sandbox Worker를 통한 격리 Java 실행 (기본 비활성화)



### `group_dataset` 응답 옵션

기존 호출과 호환되도록 기본값은 `response_format: "json"`이며 기존 `groups` 객체 배열을 그대로 반환합니다.

- `response_format: "compact"`: 반복되는 열 이름을 제거하고 `columns`에 열 이름을 한 번만, `rows`에 각 행을 배열로 반환합니다. `read_dataset_chunk`와 같은 형태입니다.
- `decimal_places`: 선택값 정수 0~12. 집계 결과를 지정한 소수 자릿수로 HALF_UP 반올림합니다. 지정하지 않으면 기존 정밀도를 유지합니다. 응답과 저장되는 집계 CSV에 동일하게 적용됩니다.

예시:

~~~json
{
  "file": "sales.csv",
  "group_column": "department",
  "aggregations": [
    { "operation": "count" },
    { "operation": "mean", "numeric_column": "ratio" }
  ],
  "response_format": "compact",
  "decimal_places": 4
}
~~~

응답 형태:

~~~json
{
  "success": true,
  "group_count": 2,
  "columns": ["department", "count", "ratio_mean"],
  "rows": [
    ["IT", 12, 0.8536],
    ["HR", 8, 0.7214]
  ],
  "output_file": "data/output/grouped-example.csv",
  "output_rows": 2
}
~~~

### `filter_dataset` 입력 스키마 (실제 런타임 기준)

MCP 서버가 등록하는 스키마는 `Main.filterSchema()`에서 생성됩니다. 필드명과 자료형은 다음과 같습니다.

| 위치 | 필드 | 자료형 | 필수 | 설명 |
|---|---|---|---|---|
| 최상위 | `file` | string | 예 | 입력 CSV 파일명 또는 처리 결과 파일 경로 |
| 최상위 | `column` | string | 아니요 | 단일 조건의 열 이름 |
| 최상위 | `operator` | string | 아니요 | 단일 조건 연산자 |
| 최상위 | `value` | string | 아니요 | 단일 조건 비교값. 숫자도 문자열로 전달 |
| 최상위 | `conditions` | array | 아니요 | 다중 조건 배열, 1~20개 |
| 조건 항목 | `column` | string | 예 | 비교할 열 |
| 조건 항목 | `operator` | string | 예 | 비교 연산자 |
| 조건 항목 | `value` | string | 예 | 비교값. 숫자도 문자열로 전달 |
| 최상위 | `condition_logic` | string | 아니요 | `and` 또는 `or` (기본값 `and`) |
| 최상위 | `include_preview` | boolean | 아니요 | 미리보기 포함 여부 (기본값 true) |
| 최상위 | `preview_limit` | integer | 아니요 | 미리보기 행 수, 0~20 (기본값 20) |
| 최상위 | `response_format` | string | 아니요 | `json` 또는 `csv` (기본값 `json`) |

**주의:** 파일 인자 이름은 `filename`이 아니라 `file`입니다. 조건의 `value`는 JSON 숫자(`5000000`)가 아니라 문자열(`"5000000"`)이어야 합니다. 단일 조건을 쓸 때는 `column`, `operator`, `value`를 최상위에 지정하고, 다중 조건을 쓸 때는 `conditions` 배열을 사용합니다. 두 방식을 혼합하지 않는 것을 권장합니다.

다중 조건 예시:

~~~json
{
  "file": "2014_usa_states.csv",
  "conditions": [
    { "column": "Population", "operator": "gte", "value": "5000000" },
    { "column": "Rank", "operator": "lte", "value": "10" }
  ],
  "condition_logic": "and",
  "include_preview": false,
  "response_format": "csv"
}
~~~

`response_format: "csv"`는 처리된 전체 행을 응답 본문으로 반환하는 옵션이 아니라, 처리 건수와 출력 파일 경로 등을 담은 짧은 요약 CSV를 반환합니다. 실제 필터 결과 전체는 `output_file`에 저장되며 `read_dataset_chunk`로 읽을 수 있습니다.

## 현재 제한 및 보안
이것은 1차 MVP입니다. CSV는 Apache Commons CSV로 처리하며 따옴표 안의 쉼표와 줄바꿈을 지원합니다. 입력 파일은 25 MiB 이하, 열 수는 256개 이하로 제한됩니다. `read_dataset_chunk`는 한 번에 최대 500행만 반환하므로 AI가 전체 파일을 한꺼번에 응답으로 받지 않고 필요한 구간을 나눠 읽을 수 있습니다. `group_dataset`은 파일을 순차적으로 읽으며 집계 상태는 그룹당 소량의 숫자만 메모리에 보관하고 그룹 수를 1000개로 제한합니다. `analyze_dataset`, `group_dataset`, `filter_dataset`, `sort_dataset`은 결과 CSV를 `data/output/`에 생성하며, `read_dataset_chunk`와 후속 `filter_dataset`, `sort_dataset`, `group_dataset`, `transform_file`에서 이 파일을 재사용할 수 있습니다. `transform_file`은 열 선택·제거·이름 변경을 지원하며 RFC 4180 CSV의 따옴표, 쉼표, 줄바꿈 값을 보존합니다. 각 결과는 JSON 미리보기/통계와 함께 `output_file`, `output_rows`, `output_columns` 메타데이터를 제공합니다. `sort_dataset`은 20 MiB 이하의 파일에 메모리 정렬을 우선 시도하지만, JVM 최대 힙의 25%를 넘지 않는 예산과 최소 1/3 힙 예약량을 적용하고 행·셀 상한도 검사합니다. 메모리 정렬은 한 번에 하나만 허용하며, 예산을 초과하거나 20 MiB를 넘으면 외부 병합 정렬로 전환합니다. 외부 정렬 청크도 추정 메모리 8 MiB 또는 5,000행 상한 중 먼저 도달하는 기준으로 나눠 넓은 CSV에서 청크 메모리가 커지지 않게 합니다. 임시 run 파일은 성공·실패·취소 시 정리하며, 원본은 보존하고 정렬된 새 CSV를 출력합니다. 숫자 정렬에서는 해당 열의 모든 값이 유한한 숫자여야 합니다. `benchmark_dataset`은 5/20/25 MiB 및 최대 256열의 합성 데이터를 지원하며 JVM 최대 힙, 정렬 시점의 실제 메모리 예산, 메모리 정렬 시 추정 사용량, 힙 풀별 peak 합계를 반환합니다.

`execute_code`는 기본적으로 비활성화되어 있습니다. 실행은 별도 Sandbox Worker 프로세스가 담당하며, Axiom MCP 본체에는 Docker daemon 접근 권한을 부여하지 않습니다. 실행 컨테이너는 네트워크 차단, 메모리 128 MiB, CPU 0.5개, PID 32개, 읽기 전용 루트 파일시스템, 비특권 UID, capability 제거, no-new-privileges, 30초 이하 시간 제한을 적용합니다. 소스 파일만 읽기 전용으로 마운트하며 컴파일 결과는 임시 tmpfs에 생성합니다. 소스 크기는 64 KiB, 출력은 stdout/stderr는 각각 최대 64 KiB만 보관하며 초과 데이터는 버리면서 스트림을 계속 비웁니다. 컨테이너 파일 크기와 열린 파일 수도 제한합니다. Axiom 서비스가 Docker daemon에 접근할 수 없는 Render 배포에서는 이 기능을 활성화하지 마세요. Docker socket을 공개 인터넷이나 신뢰할 수 없는 컨테이너에 노출하면 안 됩니다.

비동기 작업은 `submit_batch`에 `tool_name`과 `arguments`를 전달해 지원 도구를 백그라운드에서 실행할 수 있습니다. `cancel_task`는 실행 스레드에 인터럽트를 전달하며, 행렬 연산과 CSV 순회·정렬은 취소 신호를 주기적으로 확인해 작업을 중단합니다. 최대 2개 동시 실행, 32개 대기, 100개 작업 기록으로 제한됩니다. 작업 결과는 메모리에만 임시 저장됩니다. `get_task_result`는 회수 확인 전까지 반복 조회할 수 있고, AI가 `acknowledge_task`를 호출하면 즉시 삭제됩니다. 미회수 결과도 자동 만료되며, 서버 재시작 시 모든 작업 기록과 결과는 사라집니다. 따라서 장기 보관이나 재시작 이후 복구는 보장하지 않습니다. 행렬 연산은 입력 행렬당 최대 128×128로 제한됩니다.

MCP 프로토콜 처리는 공식 MCP Java SDK 2.2.1에 위임합니다. STDIO와 Streamable HTTP를 지원하며, HTTP 세션·프로토콜 버전 협상·JSON-RPC 메시지 처리·JSON/SSE 응답 프레이밍은 SDK가 담당합니다. 도구 입력은 등록된 JSON Schema로 검증합니다. Streamable HTTP 세션은 메모리에 보관되므로 서버 재시작 시 기존 세션은 만료됩니다.



### Java 코드 샌드박스 (별도 전용 Worker 전용)

전용 Linux VM/호스트에서 아래 두 이미지를 빌드합니다. Worker 이미지는 Docker CLI를 포함하고, 실제 Docker daemon은 호스트에서 제공합니다:
~~~bash
docker build -f Dockerfile.sandbox -t axiom-java-sandbox:latest .
docker build -f Dockerfile.worker -t axiom-sandbox-worker:latest .
~~~

Worker 컨테이너가 Docker daemon에 전달하는 bind-mount 경로는 호스트에서도 동일해야 합니다. Worker 호스트에서 실행:
~~~bash
sudo mkdir -p /opt/axiom-worker/tmp
sudo chown 10001:10001 /opt/axiom-worker/tmp
export AXIOM_SANDBOX_WORKER_TOKEN="$(openssl rand -hex 32)"
export DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
docker run -d --restart unless-stopped --name axiom-sandbox-worker \
  --group-add "$DOCKER_GID" \
  -p 127.0.0.1:8090:8090 \
  -e PORT=8090 \
  -e AXIOM_SANDBOX_WORKER_TOKEN="$AXIOM_SANDBOX_WORKER_TOKEN" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v /opt/axiom-worker/tmp:/opt/axiom-worker/tmp \
  axiom-sandbox-worker:latest
~~~

앞단에 TLS 역방향 프록시를 두고 Axiom 본체에서 접근 가능한 비공개 HTTPS 주소만 노출합니다. Docker socket은 호스트 관리자 권한과 동등하므로 이 Worker를 일반 앱과 공유하거나 공개 포트로 직접 노출하지 마세요. Worker 컨테이너는 소스 임시 디렉터리도 호스트와 동일 경로로 공유해야 Docker daemon이 bind mount를 찾을 수 있습니다.

Worker는 `GET /health`와 인증된 `POST /execute`만 제공합니다. 요청 본문은 400 KiB, Java 소스는 UTF-8 기준 64 KiB, 실행 제한은 1~30초입니다. Axiom 본체에는 Worker의 HTTPS URL과 동일한 토큰을 설정합니다. 로컬 테스트에서만 localhost HTTP가 허용됩니다:
~~~bash
export AXIOM_SANDBOX_ENABLED=true
export AXIOM_SANDBOX_WORKER_URL=https://your-private-worker.example
export AXIOM_SANDBOX_WORKER_TOKEN="same-worker-secret"
~~~

MCP 도구 `execute_code` 인자:
- `language`: `java`
- `code`: `public class Main { public static void main(String[] args) { System.out.println("Hello"); } }`
- `timeout_seconds`: 1~30 (기본 10)

Worker는 Docker daemon 권한을 가지므로 사실상 호스트 제어 권한을 가진 신뢰 경계입니다. 인터넷에 직접 공개하지 말고 전용 VM/호스트, 방화벽, HTTPS, 강한 토큰을 사용하세요. Render의 기존 Axiom 본체에서는 Worker URL과 토큰을 설정하지 말고 비활성화 상태를 유지하세요. 추가 보안 검토 전까지 공개 멀티테넌트 서비스에 적합하지 않습니다.

## Remote MCP over Streamable HTTP

The server also exposes an unauthenticated `GET /health` endpoint for hosting-provider health checks. It returns only `ok` and does not expose configuration or secrets.

The server exposes the official MCP SDK Streamable HTTP transport at `/mcp`. It performs protocol-version negotiation and session management; depending on the request, responses may use JSON or an SSE stream. MCP clients should manage initialization and session headers automatically. Requests require a bearer token and both `application/json` and `text/event-stream` in `Accept`. Request bodies are limited to 27 MiB (CSV uploads are limited to 25 MiB). Requests carrying an `Origin` header are rejected unless that exact origin is configured in `AXIOM_ALLOWED_ORIGIN`.

Linux/macOS:
~~~bash
export AXIOM_API_TOKEN="$(openssl rand -hex 32)"
export PORT=8080
# Optional: only if a browser-based client with this exact Origin must connect
# export AXIOM_ALLOWED_ORIGIN="https://your-client.example"
java -jar build/libs/axiom-engine-0.1.0.jar --http
~~~

PowerShell:
~~~powershell
$env:AXIOM_API_TOKEN = "replace-with-a-long-random-secret"
$env:PORT = "8080"
# Optional: only if a browser-based client with this exact Origin must connect
# $env:AXIOM_ALLOWED_ORIGIN = "https://your-client.example"
java -jar .\build\libs\axiom-engine-0.1.0.jar --http
~~~

Connect with an MCP client using the Streamable HTTP transport URL `https://HOST/mcp` and the bearer token. The SDK handles `initialize`, `notifications/initialized`, session IDs, protocol-version headers, and JSON/SSE negotiation. The `/health` endpoint remains unauthenticated for Render health checks.

Do not expose the plain-HTTP listener directly to the public internet. Put it behind a TLS reverse proxy or use the hosting provider's TLS endpoint. Store the token in the hosting provider's secret manager, never in Git.


## Multi-AI API keys (HTTP deployment)

HTTP 배포에서는 기존 `AXIOM_API_TOKEN`을 소유자/관리자 키로 유지하면서 별도 클라이언트용 키를 발급할 수 있습니다. API 키 레지스트리는 CSV와 같은 S3 호환 버킷의 `control/api-keys/` prefix에 저장됩니다. 따라서 위의 Tigris/S3 환경 변수 네 가지가 모두 설정되어 있어야 합니다.

관리 API는 기존 소유자 토큰만 사용할 수 있습니다. 아래 예시의 `$AXIOM_API_TOKEN`은 서버의 기존 관리자 토큰입니다.

```bash
# 키 목록 (토큰 원문은 반환하지 않음)
curl -H "Authorization: Bearer $AXIOM_API_TOKEN" \
  https://HOST/admin/api-keys

# 새 클라이언트 키 발급 (token은 생성 응답에서 한 번만 반환)
curl -X POST https://HOST/admin/api-keys \
  -H "Authorization: Bearer $AXIOM_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"my-ai-client"}'

# 키 폐기 (발급 응답의 id 사용)
curl -X DELETE https://HOST/admin/api-keys/KEY_ID \
  -H "Authorization: Bearer $AXIOM_API_TOKEN"
```

발급된 `axm_live_...` 토큰은 MCP 클라이언트의 `/mcp` Bearer 토큰으로 사용합니다. 기존 `AXIOM_API_TOKEN` 인증도 그대로 유효하므로 기존 Claude 연결을 교체할 필요가 없습니다. 키 레코드에는 토큰 원문 대신 SHA-256 해시만 저장합니다. 발급 직후 토큰을 안전한 비밀 저장소에 보관하세요. 분실하면 다시 조회할 수 없고 새 키를 발급해야 합니다.

API 키별 호출량은 분당 600회가 기본이며 `AXIOM_API_KEY_REQUESTS_PER_MINUTE` 환경 변수로 조정할 수 있습니다. 초과 요청은 HTTP 429와 `Retry-After` 헤더를 반환합니다. 기존 관리자 토큰은 제한 대상이 아닙니다. 사용량 통계는 MCP HTTP 요청 기준이며 도구 호출 횟수와 같지 않을 수 있고, 여러 서버 인스턴스 간 정확한 사용량 원자성은 제공하지 않습니다. 이 기능은 HTTP 배포 전용이며 STDIO 인증 동작은 변경하지 않습니다.

## Docker deployment image

Build the image:
~~~bash
docker build -t axiom-engine .
~~~

Run it with a long random bearer token and a persistent data volume:
~~~bash
docker run --rm -p 8080:8080 \\
  -e AXIOM_API_TOKEN="replace-with-a-long-random-secret" \\
  -v axiom-data:/app/data \\
  axiom-engine
~~~

The container runs as an unprivileged user. Keep the token in your hosting provider's secret manager and terminate HTTPS at the provider's TLS proxy. The container image does not make arbitrary code execution available; \`execute_code\` remains disabled.


## 무료 Render 운영

VPS 없이 Render Free에서 운영하는 구성과 제한은 [deployment/RENDER_FREE_MODE.md](deployment/RENDER_FREE_MODE.md)를 참고하세요. 이 구성에서는 `execute_code`가 명시적으로 비활성화되며 별도 Sandbox Worker가 필요하지 않습니다.


## In-memory CSV pipeline and adaptive sorting

`pipeline_dataset` reads the source CSV once, applies up to 20 filters, optional grouped aggregations, and optional sorting in memory, then writes only the final CSV output. This avoids separate MCP round trips and intermediate CSV persistence for the combined workflow. The tool returns stage row counts and a small preview. Input files remain subject to the existing CSV size limit and the service's available memory.

Example:

```json
{
  "file": "sales.csv",
  "filters": [
    { "column": "salary", "operator": "gte", "value": "4000" }
  ],
  "condition_logic": "and",
  "group": {
    "group_column": "department",
    "aggregations": [
      { "operation": "count" },
      { "operation": "mean", "numeric_column": "salary" }
    ],
    "decimal_places": 2
  },
  "sort": {
    "column": "salary_mean",
    "sort_type": "numeric",
    "order": "desc"
  }
}
```

`sort_dataset` attempts in-memory sorting only for files up to 20 MiB, subject to a dynamic budget capped at 25% of JVM max heap, a reserved heap safety margin, 250,000 rows, and 5,000,000 cells. Only one in-memory sort may run at a time; when any guard is exceeded, it falls back to external merge sort. `benchmark_dataset` supports 5, 20, and 25 MiB files plus up to 252 extra columns (256 total), and reports JVM max heap and sum of per-pool JVM heap peak metrics.
