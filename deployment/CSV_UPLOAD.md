# CSV 업로드 도구

Claude 등 MCP 클라이언트가 만든 CSV를 Axiom Engine 서버의 `data/input`에 전달하기 위한 기능이다.

## 사용 순서

1. `upload_dataset` 호출
   - `file`: 경로가 아닌 파일명만 지정하고 `.csv` 확장자를 사용한다.
   - `content`: CSV 원문 문자열을 전달한다.
   - 최대 25 MiB, 최대 256열 제한을 적용한다.
   - 같은 이름의 파일이 이미 있으면 덮어쓰지 않고 오류를 반환한다.
2. 반환된 `file` 값을 기존 도구에 전달한다.
   - `analyze_dataset`
   - `filter_dataset`
   - `group_dataset`
   - `sort_dataset`
   - `read_dataset_chunk`
   - `transform_file`
3. 작업이 끝나면 `delete_dataset`으로 입력 파일을 삭제한다.

## 보안 및 운영

- 파일명만 허용하며 디렉터리 구분자와 심볼릭 링크를 거부한다.
- 업로드는 새 파일 생성 방식이므로 기존 파일을 덮어쓰지 않는다.
- CSV 헤더 및 행의 열 개수를 검증한다.
- MCP HTTP 요청 본문 한도는 27 MiB로 조정되었다. CSV 파일 자체 한도는 25 MiB다.
- Render Free 인스턴스는 영구 디스크가 없고 재시작/슬립 시 파일이 사라질 수 있다. 중요한 데이터 저장소로 사용하지 않는다.
- 업로드한 파일은 자동 만료되지 않는다. 사용 후 `delete_dataset`으로 지우는 것을 권장한다.
