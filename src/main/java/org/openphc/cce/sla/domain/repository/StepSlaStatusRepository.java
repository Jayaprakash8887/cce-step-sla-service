package org.openphc.cce.sla.domain.repository;

import org.openphc.cce.common.entity.StepInstance;
import org.openphc.cce.common.enums.SlaStatus;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * The evaluator's one write to {@code step_instance}: its {@code sla_status}, and nothing else of the row.
 *
 * <p>The step is read when its row is fetched, and Matcher can complete it before the evaluator's
 * transaction commits. Saving the entity writes every column back as it was read, so it would undo that
 * completion: {@code step_status} back to {@code NOT_STARTED}, and {@code completed_at},
 * {@code completed_by_source} and {@code matched_event_id} cleared. This update leaves Matcher's columns
 * as Matcher left them.
 */
public interface StepSlaStatusRepository extends Repository<StepInstance, UUID> {

    /**
     * A bulk update: it bypasses the persistence context, so the caller refreshes the step afterwards
     * to see the row as it now stands.
     *
     * @return the number of rows updated: 1, or 0 if the step no longer exists
     */
    @Modifying
    @Query("UPDATE StepInstance s SET s.slaStatus = :slaStatus, s.updatedAt = :updatedAt WHERE s.id = :id")
    int updateSlaStatus(@Param("id") UUID id,
                        @Param("slaStatus") SlaStatus slaStatus,
                        @Param("updatedAt") OffsetDateTime updatedAt);
}
