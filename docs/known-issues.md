# Known Issues — Step SLA Service

Known limits of this service that are not planned for a fix, and two in the Matcher Service that come
from the same late-arriving events. Each one says when it happens, what you see, and why it stays.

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

## 3. An order violation is not recorded once a newer visit has opened (Matcher Service)

**What happens.** The Matcher Service records an `ORDER_VIOLATION` when a step was done before a step
that must come first. If the first step's event arrives late, Matcher checks again when it lands, using
the clinical times. But when the first step is in a repeating group (for example a visit), Matcher only
looks at the group's latest cycle. If a newer cycle has opened by the time the late event lands, the
violation is not recorded.

**Example.**

- The protocol has a repeating visit group with a prescription step. A treatment step outside the group
  must come after the prescription.
- In visit 1, the prescription is not recorded in time. It becomes `MISSED`.
- The treatment is completed at 15:00. A `MISSED` prescription counts as settled, so there is no
  violation yet.
- Visit 2 opens.
- Visit 1's prescription event arrives late. Its clinical time is 16:00, after the treatment.
- The treatment was done before the prescription, so this is an order violation. But Matcher now looks
  only at visit 2's prescription. No `ORDER_VIOLATION` is recorded.

If the late event had landed before visit 2 opened, the violation would have been recorded.

**When it happens.** Only when all of these are true:

- the step that must come first is in a repeating group;
- its event arrives late, after a newer cycle of that group has opened;
- both steps carry a clinical time with a time of day.

**What you see.** No `ORDER_VIOLATION` for that treatment, and no alert for it.

**Why it stays.** A fix would need Matcher to know which cycle was the latest when the treatment was
completed. Nothing stores that today. This is a corner case, so it was left as it is.

## 4. A false order violation stays when events arrive in the reverse order (Matcher Service)

**What happens.** The Matcher Service records an `ORDER_VIOLATION` when a step is completed while a step
that must come first is still outstanding. It decides from the events it has received so far. If the
two events arrive in the reverse order, the violation is recorded. When the first step's event lands
later, with a clinical time showing it was done first, the violation is not withdrawn.

**Example.**

- Vitals must come before the review.
- A nurse takes the vitals at 09:00. The doctor does the review at 09:05.
- The review's event is delivered first. The vitals are still outstanding, so Matcher records an
  `ORDER_VIOLATION` on the review, naming the vitals.
- The vitals' event is delivered later. Its clinical time, 09:00, shows the vitals were taken first.
- The `ORDER_VIOLATION` stays, and so does any alert it raised.

When the events arrive in the order the work was done, there is no false violation.

**When it happens.** When the step that must come first has its event delivered after the later step's
event: an offline facility, a replay or back-fill, or two systems sending at different speeds.

**What you see.** An `ORDER_VIOLATION` on the later step, and its alert, although the steps were done in
the right order.

**Why it stays.** A fix was considered: withdraw the violation when the late event shows the order was
right. It was set aside together with issue 1, because both would let a recorded deviation be taken back.
