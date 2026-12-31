package com.chreplicator;

import com.chreplicator.Planner.Bucket;
import com.chreplicator.Planner.Part;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PlannerTest {

    private static final Slice ALL = new Slice(null, null, 5L, 9L);

    @Test
    void partsCoverTheWholeSliceWithoutGaps() {
        var buckets = List.of(new Bucket(0, 40), new Bucket(60, 70), new Bucket(600, 10), new Bucket(660, 500), new Bucket(720, 1));
        List<Part> parts = Planner.split(ALL, buckets, 100);
        assertThat(parts).containsExactly(
                new Part(new Slice(null, 600L, 5L, 9L), 110),
                new Part(new Slice(600L, 720L, 5L, 9L), 510),
                new Part(new Slice(720L, null, 5L, 9L), 1));
    }

    @Test
    void fewRowsMakeOnePart() {
        assertThat(Planner.split(ALL, List.of(new Bucket(0, 1), new Bucket(60, 1)), 100)).containsExactly(new Part(ALL, 2));
        assertThat(Planner.split(ALL, List.of(), 100)).isEmpty();
    }

    @Test
    void joinsOnlyNeighboursAndOnlyUpToTheLimit() {
        var hours = List.of(new Bucket(0, 30), new Bucket(3600, 30), new Bucket(7200, 60), new Bucket(36000, 5));
        assertThat(Planner.join(ALL, hours, 3600, 100)).containsExactly(
                new Part(new Slice(0L, 7200L, 5L, 9L), 60),
                new Part(new Slice(7200L, 10800L, 5L, 9L), 60),
                new Part(new Slice(36000L, 39600L, 5L, 9L), 5));
    }
}
