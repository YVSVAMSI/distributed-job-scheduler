# Interview walkthrough

**Why can a lease holder still be dangerous?**

Imagine worker A pauses with token 7. Its lease expires, B claims token 8 and finishes. A resumes with its old result. The database locks the run and rejects 7 against 8. Expiry also blocks A before a replacement has arrived. Run TestZombie and TestLateCompletion to see both cases.

**What happens when schedulers disagree on shard ownership?**

They may both poll. A committed transfer invalidates the previous epoch, so the old owner cannot claim or commit with it. Within an epoch the locked row and pending-state predicate serialize the transition. Only the winner receives the current ticket. Even a repeated RPC with that ticket can transition from leased to running once. The election controls distribution. PostgreSQL controls who may write.

**How does cron survive failover?**

Lock the definition and insert occurrences before advancing its cursor, all in one transaction. A crash before commit leaves the previous cursor intact. After commit the next scheduler sees the new cursor. The unique occurrence key uses an absolute instant so two distinct 02:30 occurrences during a fall transition can both be intentional.

**What if a task takes an hour?**

A short renewable lease detects failures sooner than an hour-long lease. Every third of a lease the worker asks PostgreSQL for an extension. A rejected heartbeat stops the handler. A lost connection leaves the run available for later recovery. A replacement receives a higher token.

**What if a million jobs arrive at midnight?**

The durable backlog grows. Per-tenant admission and priority determine order, workers have bounded slots, sends are staggered and overload returns work to the queue. Watch queue depth alongside lag and expirations. If lag climbs without expirations, profile claim and materialization capacity. If expirations climb, look at worker health, pool wait and RPC failures first. A single hot tenant and high cron fan-out are important follow-up benchmarks.

**Why can execution repeat?**

A worker can commit a remote side effect and die before reporting success. The replacement cannot infer whether the remote call succeeded. Pass a stable run ID to a destination that can deduplicate atomically. The lab keeps its effect and completion in the same PostgreSQL transaction. Fencing prevents stale accepted writes. Idempotency handles repeats of the same logical operation.
