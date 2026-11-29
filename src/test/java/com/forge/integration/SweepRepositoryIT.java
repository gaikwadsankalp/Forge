package com.forge.integration;

import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;

import com.forge.domain.Job;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DuplicateKeyException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SweepRepositoryIT extends SweepTestSupport {
    @Test
    void recoversOldestFirstAcrossQueuesAndRespectsBatchLimit() {
        var newest = expired(2, 10);
        var oldest = expired(2, 30);
        var middle = expired(1, 20);
        assertThat(jobs.sweepExpired(2)).isEqualTo(2);
        assertRecovery(oldest);
        assertRecovery(middle);
        assertThat(read(newest)).isEqualTo(newest);
        assertThat(jobs.findAttempts(newest.id())).isEmpty();
        assertThat(jobs.sweepExpired(2)).isOne();
        assertRecovery(newest);
        assertThat(jobs.sweepExpired(2)).isZero();
        for (var row : List.of(oldest, middle, newest)) {
            assertRecovery(row);
        }
        var reclaimed = jobs.claimNext(oldest.queue(), "worker-b", LIVE).orElseThrow();
        assertThat(reclaimed.id()).isEqualTo(oldest.id());
        assertThat(reclaimed.leaseId()).isNotEqualTo(oldest.leaseId());
        assertThat(reclaimed.attempts()).isEqualTo(2);
        assertThat(reclaimed.totalAttempts()).isEqualTo(2);
        assertOldTokenRejected(oldest);
    }

    @Test
    void leavesLiveReadySucceededAndDeadRowsAndTheirHistoriesUntouched() {
        var succeeded = running(1, LIVE);
        var dead = running(1, LIVE);
        assertThat(jobs.complete(succeeded.id(), succeeded.leaseId())).isTrue();
        assertThat(jobs.fail(dead.id(), dead.leaseId(), "failed", Duration.ZERO, false)).isTrue();
        var rows = List.of(insert(2), running(2, LIVE), read(succeeded), read(dead));
        var histories = rows.stream().map(row -> jobs.findAttempts(row.id())).toList();
        assertThat(jobs.sweepExpired(100)).isZero();
        IntStream.range(0, rows.size()).forEach(i -> {
            assertThat(read(rows.get(i))).isEqualTo(rows.get(i));
            assertThat(jobs.findAttempts(rows.get(i).id())).isEqualTo(histories.get(i));
        });
    }

    @Test
    void equalityAtSelectionIsExpiredAndLifetimeNumberIsBigint() {
        var job = running(2, LIVE);
        tx.executeWithoutResult(status -> {
            // Selection uses the very same transaction timestamp as this fixture.
            jdbc.sql("UPDATE jobs SET locked_until=now(), total_attempts=3000000000 WHERE id=:id")
                    .param("id", job.id()).update();
            var atDeadline = read(job);
            assertThat(atDeadline.attempts()).isOne();
            assertThat(jobs.sweepExpired(1)).isOne();
            assertRecovery(atDeadline);
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void historyConflictRollsBackReadyAndDeadRecovery(int max) {
        var job = expired(max, 15);
        conflict(job);
        var fixture = jobs.findAttempts(job.id());
        assertThatThrownBy(() -> jobs.sweepExpired(1)).isInstanceOf(DuplicateKeyException.class);
        assertThat(read(job)).isEqualTo(job);
        assertThat(jobs.findAttempts(job.id())).isEqualTo(fixture);
        removeConflict(job);
        assertThat(jobs.sweepExpired(1)).isOne();
        assertRecovery(job);
    }

    @Test
    void laterHistoryConflictRollsBackEarlierTransitionAndHistory() {
        var first = expired(2, 30);
        var second = expired(1, 15);
        conflict(second);
        var fixture = jobs.findAttempts(second.id());
        assertThatThrownBy(() -> jobs.sweepExpired(2)).isInstanceOf(DuplicateKeyException.class);
        assertThat(read(first)).isEqualTo(first);
        assertThat(read(second)).isEqualTo(second);
        assertThat(jobs.findAttempts(first.id())).isEmpty();
        assertThat(jobs.findAttempts(second.id())).isEqualTo(fixture);
        removeConflict(second);
        assertThat(jobs.sweepExpired(2)).isEqualTo(2);
        assertRecovery(first);
        assertRecovery(second);
    }

    private void conflict(Job job) {
        jdbc.sql("INSERT INTO job_attempts(job_id, attempt_no, outcome) VALUES (:id, :n, 'succeeded')")
                .param("id", job.id()).param("n", job.totalAttempts()).update();
    }

    private void removeConflict(Job job) {
        jdbc.sql("DELETE FROM job_attempts WHERE job_id=:id AND attempt_no=:n")
                .param("id", job.id()).param("n", job.totalAttempts()).update();
    }
}
