# 0037: A Hot Swap Replaces Only Changed Nodes

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

An update that keeps the source of a running Line was applied as a hot swap: the source kept running, but every stage and sink was created again and the old ones stopped, whatever had changed. Most components lose state that way. A sequence stage started new epochs for every key and ended the old ones with close markers, a sequence check forgot the numbers it waited for, a batch flushed early and a broker sink opened new connections. A small change, like switching a metric group of one node, restarted the audit numbers of the whole Line.

## Decision

- **Only changed nodes are replaced:** a stage or sink whose spec is equal to the running one keeps its instance with its state; new and changed nodes are created, removed and changed ones stopped. `from` is part of the spec, so a node that moves is replaced
- **Labels replace every node:** components label their own metrics with the Line's `metrics.labels` when they are created, so a change of the labels replaces every stage and sink. The node metrics are recorded by the core around the nodes; switching them replaces none
- **Build first, then switch:** every new node is built and the hold times are checked before anything changes; if that fails, only the new nodes are stopped and the old Line keeps running
- **Switch bottom-up, stop top-down:** stages get their new subscribers from the lowest to the highest, the source last, so a node is switched only once the nodes it sends to are; then the replaced nodes are stopped top-down as before, so a batch can flush into running nodes
- **Switching waits for deliveries:** stages, like sources, hold their subscribers while they deliver an event, so `SetSubscribers` returns only once the events on their way to the replaced nodes returned. This covers events a stage sends on its own, like a batch on its timer or the markers of a sequence stage
- **The plan says what changes:** a dry run's `createdNodes` and `stoppedNodes` name only the nodes a hot swap creates and stops

## Consequences

- Changing one node no longer affects the state of the others: a change to a sink below a sequence stage keeps its epochs
- A changed stateful node still starts without the state of the old one
- While a stage is switched, its new events wait until its events in flight returned, at most as long as one delivery may take. The source's `delivery_timeout` still bounds what a client waits for
- Every stage implements `SetSubscribers`; the stage base does it for all components that embed it
