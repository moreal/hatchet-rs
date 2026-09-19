# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## H2에서
- `hatchet-proto`의 tonic을 `default-features = false, features = ["codegen", "channel"]`로 줄이고 `server = ["tonic/server", "tonic/router"]`로 바꾼다 (지금은 클라이언트 전용 사용자도 axum 등 서버 스택을 컴파일한다). gzip·TLS feature는 `hatchet-client` 쪽에서 켠다.

## H5 또는 H7에서
- `/v1.V1Dispatcher/…` 경로 테스트를 `crates/hatchet-proto/tests/grpc_paths.rs`에 추가 (처음 그 서비스를 쓰는 단계에서).

## H8에서
- 통합 테스트는 feature 또는 `#[ignore]`로 분리해 `check` 잡의 `cargo test --workspace`가 Docker를 요구하지 않게 한다.

## H9에서
- 각 크레이트 패키지에 라이선스 파일·README 포함, `readme`·`keywords`·`categories`·`documentation` 메타데이터, `hatchet-proto` path 의존성에 `version` 병기.
- `hatchet-proto` 패키지에 상위 Hatchet MIT 고지(`api-contracts/LICENSE`)를 포함한다 — 생성 코드가 상위 proto 주석을 그대로 담은 파생물이다.
- CI에 `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` 잡, `[package.metadata.docs.rs] all-features = true`.
- README/CHANGELOG에 "`hatchet-proto`는 prost·tonic을 재노출하므로 그 메이저 버전 변경은 breaking"을 명시. 복사한 Hatchet 버전을 `pub const`로 노출할지 검토.
- `examples/` 위치 결정 (`crates/hatchet-client/examples/` 또는 워크스페이스 멤버).

## 언제든 (유지보수자 전용 경로, 낮은 우선순위)
- `xtask`의 `vendor::install`·`codegen::run`은 대상 디렉터리를 먼저 지운다. 중간 실패 시 부분 상태가 남는다(git으로 복구 가능). 고친다면 임시 디렉터리에 만든 뒤 교체.
- `vendor-protos`의 PID 기반 임시 디렉터리 이름 → `tempfile::TempDir`.
- `cargo test --workspace`는 `protoc-bin-vendored`가 지원하는 호스트가 필요하다(신선도 테스트). musl/BSD 기여자가 생기면 AGENTS.md에 기록.
