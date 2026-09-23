 -  Fixed: a wait for a run's result could hang for as long as another run
    waited for on the same client kept going. The engine does not answer a
    newly opened result subscription until it has a result to send, and a
    run waited for in that window was not sent to the engine until then.
    This is what made `Context::run` hang in a handler whose own run was
    being waited for on the worker's client (the parent cannot finish before
    its child is reported, and the child was never subscribed to); it
    equally held back a second `Task::run` on a client already waiting for a
    run still in progress. Every wait now goes out on the subscription as
    soon as it starts.
