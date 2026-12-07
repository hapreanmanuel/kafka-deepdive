package deepdive.settlement.messaging;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/**
 * A fixed set of single-thread lanes, picked by key: tasks with the same key run one after
 * another in the order given, tasks with different keys can run at the same time
 * (partitions-and-key-ordering).
 */
final class PlayerLanes {

    private final List<ExecutorService> lanes;

    PlayerLanes(int count) {
        this.lanes = IntStream.range(0, count)
                .mapToObj(i -> Executors.newSingleThreadExecutor())
                .toList();
    }

    void execute(String key, Runnable task) {
        lanes.get(Math.floorMod(key.hashCode(), lanes.size())).execute(task);
    }

    /** Takes no more tasks and waits, up to the timeout in all, for the ones already given. */
    void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException {
        lanes.forEach(ExecutorService::shutdown);
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        for (ExecutorService lane : lanes) {
            lane.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        }
    }
}
