 -  First release. `hatchet-client` and `hatchet-proto` share one version
    number and are released together.
 -  The minimum supported engine is Hatchet **v0.80.0**; a worker refuses to
    start against anything older. CI runs the end-to-end suite against
    `hatchet-lite` v0.80.0 and v0.107.0.
 -  The minimum supported Rust version is **1.88**, inherited from tonic 0.14.
    Raising it is a minor-version change while this crate is pre-1.0.
