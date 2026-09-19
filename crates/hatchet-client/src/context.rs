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
    #[allow(dead_code)] // Used by declare's tests now and by the worker in H5.
    pub(crate) fn placeholder() -> Self {
        Self { _private: () }
    }
}
