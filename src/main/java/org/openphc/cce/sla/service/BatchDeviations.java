package org.openphc.cce.sla.service;

import org.openphc.cce.common.deviation.DeviationRecorder;
import org.openphc.cce.common.deviation.DeviationRecorder.PendingDeviation;
import org.openphc.cce.common.entity.Deviation;
import org.openphc.cce.common.entity.StepInstance;
import org.openphc.cce.common.enums.DeviationType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * The deviations one batch of {@link SlaTransitionApplier#fetchAndApply} will record.
 *
 * <p>They are held until every row is judged, then recorded in one call, so the inserts go out as one
 * JDBC batch at commit.
 *
 * <p>There are two kinds:
 * <ul>
 *   <li>A <b>breach</b>: a deadline the step missed. It is recorded, and its intelligence actions are
 *       evaluated once the batch commits.</li>
 *   <li>A <b>back-fill</b>: the {@code OVERDUE} deviation a step revised from {@code MISSED} to
 *       {@code OVERDUE} should carry but does not. It is recorded, but raises no alert. The revision
 *       says the work was <em>less</em> late than judged. That is no reason for a new alert.</li>
 * </ul>
 */
final class BatchDeviations {

    private record Entry(PendingDeviation pending, boolean raisesIntelligence) {}

    private final List<Entry> entries = new ArrayList<>();

    /** A deadline was breached: record it, and evaluate its intelligence actions after commit. */
    void addBreach(PendingDeviation breach) {
        entries.add(new Entry(breach, true));
    }

    /** A revised verdict lacks its deviation: record it, but raise no alert for it. */
    void addBackfill(StepInstance step, DeviationType deviationType) {
        entries.add(new Entry(new PendingDeviation(step, deviationType), false));
    }

    /**
     * Drop the step's pending deviations of these types: a revision in this batch has just withdrawn
     * them, so its commit must not record them.
     */
    void drop(StepInstance step, Collection<DeviationType> deviationTypes) {
        entries.removeIf(entry -> entry.pending().step() == step
                && deviationTypes.contains(entry.pending().deviationType()));
    }

    /**
     * Record every pending deviation in one call.
     *
     * @return the ids of the ones whose intelligence actions are to be evaluated: the breaches only
     */
    List<UUID> record(DeviationRecorder deviationRecorder) {
        List<Deviation> recorded = deviationRecorder.recordDeviations(
                entries.stream().map(Entry::pending).toList());
        // recordDeviations returns the deviations in the order given, so each lines up with its entry.
        List<UUID> raisingIntelligence = new ArrayList<>();
        for (int i = 0; i < recorded.size(); i++) {
            if (entries.get(i).raisesIntelligence()) {
                raisingIntelligence.add(recorded.get(i).getId());
            }
        }
        return raisingIntelligence;
    }
}
