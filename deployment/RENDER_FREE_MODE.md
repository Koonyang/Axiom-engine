# Render Free 운영 모드

Axiom Engine 본체는 Render Free 웹 서비스로 운영할 수 있습니다. 별도 VPS나 Sandbox Worker는 이 모드에서 사용하지 않습니다.

## 지원 기능

- 공식 MCP Java SDK 2.2.1 기반 Streamable HTTP 및 bearer-token 인증
- MCP protocol-version negotiation, session management, JSON/SSE response framing
- 기본 수학 연산과 행렬 연산
- CSV 업로드(최대 25 MiB), 요약 분석, 필터링, 그룹 집계, 정렬, 열 변환(선택·제거·이름 변경), 계산 열 추가, 페이지 단위 조회
- 서버 내부 CSV 성능 벤치마크(5/20 MiB)
- 비동기 작업 등록·조회·취소·결과 회수

## 비활성화되는 기능

- `execute_code`는 `AXIOM_SANDBOX_ENABLED=false`로 명시적으로 비활성화합니다.
- `AXIOM_SANDBOX_WORKER_URL` 및 `AXIOM_SANDBOX_WORKER_TOKEN`은 설정하지 않습니다.
- 별도 Linux 호스트, Docker daemon, 유료 VPS가 필요하지 않습니다.

## Render 설정

저장소의 `render.yaml`은 `plan: free`와 `AXIOM_SANDBOX_ENABLED=false`를 선언합니다. Render Blueprint로 서비스를 생성하거나 동기화하면 이 구성이 적용됩니다. 이미 수동으로 환경 변수를 관리 중이라면 Render 대시보드에서 `AXIOM_SANDBOX_ENABLED=false`를 확인하세요.

Render Free 서비스는 유휴 시간 이후 절전될 수 있고, 다시 요청이 오면 깨어나는 데 시간이 걸릴 수 있습니다. 무료 인스턴스의 CPU/RAM 제한에 따라 큰 CSV나 무거운 계산은 실패하거나 느려질 수 있습니다.

작업 큐와 작업 결과는 프로세스 메모리에만 저장됩니다. 서버 재시작·절전 후 복구를 보장하지 않으므로 중요한 결과는 AI 클라이언트가 가져간 뒤 자체 저장소에 보관해야 합니다.

## 나중에 샌드박스가 필요해지면

기존 전용 Worker 배포 절차를 별도로 사용할 수 있습니다. Worker를 배포하기 전까지는 Render 서비스에 Worker URL이나 토큰을 추가하지 말고 코드 실행을 계속 비활성화합니다.


## Optional durable CSV storage

Render Free local files are ephemeral. To retain uploaded and generated CSV files across restarts and deploys, configure an S3-compatible object store such as Tigris or Cloudflare R2 using `AXIOM_S3_ENDPOINT`, `AXIOM_S3_BUCKET`, `AXIOM_S3_ACCESS_KEY`, and `AXIOM_S3_SECRET_KEY`. For Tigris, use `https://t3.storage.dev` as the endpoint and `auto` as the region. Optional `AXIOM_S3_REGION` defaults to `auto`. When all four required variables are present, startup restores objects under `input/` and `output/`; uploads, generated CSV outputs, and input-file deletions are synchronized. Leave all four required variables unset to keep the current ephemeral local-storage behavior. Do not commit credentials; grant the service credentials access only to the dedicated bucket. CSV objects are limited to 25 MiB. Async task records and results remain in memory and are not persisted.
