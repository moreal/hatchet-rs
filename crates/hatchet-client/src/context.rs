//! The context handed to a task handler.

/// What a running task knows about itself and can ask of the engine.
///
/// Pre-alpha: the accessors and actions arrive with the worker runtime.
#[derive(Debug, Clone)]
pub struct Context {
    _private: (),
}

impl Context {
    /// A context with nothing behind it, for exercising handlers in tests
    /// until the worker runtime provides the real one.
    // Called by the worker (H5).
    #[allow(dead_code)]
    pub(crate) fn placeholder() -> Self {
        Self { _private: () }
    }
}
