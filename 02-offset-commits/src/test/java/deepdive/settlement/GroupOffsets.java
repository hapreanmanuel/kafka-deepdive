package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/** What a consumer group has committed, read from outside the way an operator would. */
final class GroupOffsets {

    private GroupOffsets() {
    }

    /** The group's committed offset in partition 0 of the topic, or -1 if it never committed there. */
    static long committed(String group, String topic) {
        try (Admin admin = DeepdiveKafka.admin()) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get();
            OffsetAndMetadata offset = offsets.get(new TopicPartition(topic, 0));
            return offset == null ? -1 : offset.offset();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read the offsets of " + group, e.getCause());
        }
    }

    /**
     * Waits up to the timeout for the committed offset to become the expected one, reading it every
     * 100 ms; returns the last value read.
     */
    static long awaitCommitted(String group, String topic, long expected, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        long committed = committed(group, topic);
        while (committed != expected && System.nanoTime() < deadline) {
            Thread.sleep(100);
            committed = committed(group, topic);
        }
        return committed;
    }
}
