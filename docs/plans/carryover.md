# 단계 간 이월 메모

각 단계의 최종 리뷰에서 나온, 이후 단계에서 처리할 항목. 해당 단계 계획을 쓸 때 반영하고 지운다.

## H1에서
- CI의 clippy·test에 `--locked` 추가 (의존성이 생기는 시점).
- `[workspace.dependencies]`로 tonic·prost 버전을 한곳에서 관리 (같은 메이저 계열 제약).
- `rust-version`을 tonic/prost가 실제로 요구하는 값으로 의도적으로 올린다 (resolver 3은 MSRV에 맞춰 조용히 구버전을 고른다). `xtask/Cargo.toml`에도 `rust-version.workspace = true`.
- 생성 코드 lint 예외는 생성 파일이 아니라 `lib.rs` 래퍼의 `#[allow]` 또는 `Cargo.toml`의 `[lints]`로 (codegen 결정성 유지).
- CI 툴체인 고정 여부 결정 (`-D warnings` + 떠다니는 stable은 새 lint로 깨질 수 있음), MSRV 잡 추가 검토.
- CI nit: `concurrency` 취소 그룹, `cargo fmt --all --check`.

## H8에서
- 통합 테스트는 feature 또는 `#[ignore]`로 분리해 `check` 잡의 `cargo test --workspace`가 Docker를 요구하지 않게 한다.

## H9에서
- 각 크레이트 패키지에 라이선스 파일·README 포함, `readme`·`keywords`·`categories`·`documentation` 메타데이터, `hatchet-proto` path 의존성에 `version` 병기.
- `examples/` 위치 결정 (`crates/hatchet-client/examples/` 또는 워크스페이스 멤버).
