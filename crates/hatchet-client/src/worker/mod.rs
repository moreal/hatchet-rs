//! The worker runtime: the pieces that keep a worker connected to the engine
//! and run the actions it hands out.

#[allow(dead_code)] // Wired into Worker in the next task.
pub(crate) mod events;
#[allow(dead_code)] // Wired into Worker in the next task.
pub(crate) mod heartbeat;
#[allow(dead_code)] // Wired into Worker in the next task.
pub(crate) mod listener;
#[allow(dead_code)] // Wired into Worker in the next task.
pub(crate) mod runner;
