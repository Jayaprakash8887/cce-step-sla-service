package org.openphc.cce.sla.domain.repository;

import org.openphc.cce.common.entity.StepInstance;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;

/**
 * The evaluator's one write to {@code step_instance}: each judged step's {@code sla_status}, and nothing
 * else of the row.
 *
 * <p>The step is read when its row is fetched, and the fetch does not lock it, so Matcher can complete
 * it before the evaluator's transaction commits. Saving the entity would write every column back as it
 * was read and undo that completion: {@code step_status} back to {@code NOT_STARTED}, and
 * {@code completed_at}, {@code completed_by_source} and {@code matched_event_id} cleared. This update
 * leaves Matcher's columns as Matcher left them.
 *
 * <p>The whole batch's verdicts go out as one JDBC batch, as the entity's dirty-checked update did,
 * inside the applier's transaction (the JPA transaction manager shares its connection with
 * {@link JdbcTemplate}).
 */
@Repository
public class StepSlaStatusWriter {

    static final String UPDATE_SLA_STATUS = "UPDATE step_instance SET sla_status = ?, updated_at = ? WHERE id = ?";

    private final JdbcTemplate jdbcTemplate;

    public StepSlaStatusWriter(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /** Writes each step's {@code sla_status}, as it stands in memory, and {@code updated_at}. */
    public void write(Collection<StepInstance> steps) {
        OffsetDateTime updatedAt = OffsetDateTime.now(ZoneOffset.UTC);
        jdbcTemplate.batchUpdate(UPDATE_SLA_STATUS, steps, steps.size(), (statement, step) -> {
            statement.setString(1, step.getSlaStatus().name());
            statement.setObject(2, updatedAt);
            statement.setObject(3, step.getId());
        });
    }
}
