# Known Issues — Step SLA Service

Known limits of this service that are not planned for a fix. Each one says when it happens, what you
see, and why it stays.

## 1. A late-arriving event does not change an SLA verdict

**What happens.** This service judges a deadline when it falls. It uses only the events recorded by
then. If a step's event arrives after the step's missed date, the step stays `MISSED`. This is true
even when the event's clinical time shows the work was done before the missed date, or even on time.

**Example.**

- Vitals are due at 10:00. They count as missed at 12:00.
- A nurse takes the vitals at 11:00, at a facility that is offline.
- At 10:00 no event has arrived, so the step becomes `OVERDUE`.
- At 12:00 still no event has arrived, so the step becomes `MISSED`.
- The facility comes back online. The event is delivered the next day.
- The step is now completed, with `completed_at` = 11:00. Its `sla_status` stays `MISSED`.

The same happens if the vitals were taken at 09:50, before the due date. The step still stays `MISSED`.

**When it happens.** Whenever an event reaches the Matcher Service after the step's deadlines have
passed:

- a facility that was offline, and sends its events later;
- an Event Replay: events published again after a fix;
- a back-fill of historical events.

For a replay or back-fill you run yourself, stop this service first. Start it again once the Matcher
Service has caught up. See
[Architecture — Operational prerequisite](architecture-overview.md#operational-prerequisite--event-replay).
An offline facility cannot be handled that way.

**What you see.**

- The step is completed, and its `completed_at` is before the missed date. But its `sla_status` is
  `MISSED`.
- Reports count the step as missed.
- If the work was on time, Matcher writes a `MET_CONDITION_REACHED` row. This service does not write
  `MET` over `MISSED`, so the row is consumed and counted in `cce.sla.transitions.skipped`.

**Why it stays.** A fix was considered: revise the verdict from the event's clinical time. It was set
aside. This is a corner case, and the fix would add a second way for a verdict to change.

## 2. Alerts are not recalled

**What happens.** A step judged as in issue 1 keeps its `OVERDUE` and `MISSED` deviations. The
intelligence alerts those deviations raised also stand. Nothing is withdrawn, and nothing is recalled.

**Example.** In the vitals example above, the step has an `OVERDUE` deviation from 10:00 and a `MISSED`
deviation from 12:00. If the protocol raises an alert on a missed step, a care worker got that alert at
12:00. The event that arrives the next day does not remove the deviations. It does not cancel or
correct the alert either.

**What you see.** The deviations stay in `deviation` and in analytics. Their alerts stay in
`intelligence_event_log`, and are not followed by any correction.
