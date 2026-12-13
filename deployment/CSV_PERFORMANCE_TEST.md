# CSV 성능 벤치마크

Axiom Engine의 CSV 처리 한계(입력 파일 25 MiB)를 확인하기 위한 선택 실행 테스트입니다.

## 실행

JDK 21과 Gradle이 설치된 개발 환경에서 저장소 루트 기준으로 실행합니다.

```bash
gradle test -Daxiom.perf=true --tests com.axiom.CsvPerformanceTest
```

기본 CI에서는 실행하지 않습니다. CI 러너별 메모리와 CPU 차이로 성능 측정값이 흔들리기 때문입니다.

## 측정 항목

테스트는 약 5 MiB와 20 MiB CSV를 생성하고 아래 도구 구현을 직접 호출합니다.

- `analyze_dataset`
- `filter_dataset`
- `group_dataset` (count/sum/mean/min/max 한 번에 실행)
- `sort_dataset` (숫자 오름차순)
- `read_dataset_chunk` (500행)

각 작업의 경과 시간, 입력 크기/행 수, 생성된 출력 크기를 출력합니다. 힙 수치는 작업 전후의 샘플일 뿐 순간 최대 메모리 사용량(peak RSS/heap)이 아닙니다. 실제 운영 메모리 한계를 판정할 때는 별도로 JVM/컨테이너 메모리 모니터링을 사용해야 합니다.

## 해석 시 주의

- 20 MiB는 현재 25 MiB 파일 제한에 가까운 테스트이며, 25 MiB 초과 파일을 허용하는 테스트가 아닙니다.
- 정렬은 모든 행을 메모리에 적재하므로 다른 CSV 연산보다 메모리 사용량이 클 수 있습니다.
- 테스트는 알고리즘 실행시간을 비교하는 벤치마크이지, Render Free 인스턴스의 성능을 보증하지 않습니다.
- Render Free의 파일시스템은 영속 저장소가 아니므로 재배포 후 테스트 파일이 남는다고 가정하면 안 됩니다.
- 운영 환경 검증은 동일한 생성 데이터로 업로드한 뒤 MCP 도구를 호출하고, 결과 행 수와 집계값을 독립적으로 대조해야 합니다.
