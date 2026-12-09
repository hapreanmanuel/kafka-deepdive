package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** What a consumer group has committed, and how far behind it is, read from outside the way an operator would. */
final class GroupOffsets {

    private GroupOffsets() {
    }

    /** Per partition number, the group's committed offset, or -1 where it never committed. */
    static Map<Integer, Long> committed(String group, String topic, int partitions) {
        try (Admin admin = DeepdiveKafka.admin()) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get();
            Map<Integer, Long> committed = new TreeMap<>();
            for (int p = 0; p < partitions; p++) {
                OffsetAndMetadata offset = offsets.get(new TopicPartition(topic, p));
                committed.put(p, offset == null ? -1 : offset.offset());
            }
            return committed;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read the offsets of " + group, e.getCause());
        }
    }

    /** Per partition number, the end offset: the offset the next record published there will get. */
    static Map<Integer, Long> ends(String topic, int partitions) {
        try (Admin admin = DeepdiveKafka.admin()) {
            Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, partitions)
                    .mapToObj(p -> new TopicPartition(topic, p))
                    .collect(Collectors.toMap(Function.identity(), p -> OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> result = admin.listOffsets(latest).all().get();
            Map<Integer, Long> ends = new TreeMap<>();
            result.forEach((partition, info) -> ends.put(partition.partition(), info.offset()));
            return ends;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read the end offsets of " + topic, e.getCause());
        }
    }

    /** The group's lag: records published but not yet committed, over every partition. */
    static long lag(String group, String topic, int partitions) {
        Map<Integer, Long> committed = committed(group, topic, partitions);
        Map<Integer, Long> ends = ends(topic, partitions);
        return ends.entrySet().stream()
                .mapToLong(e -> e.getValue() - Math.max(0, committed.get(e.getKey())))
                .sum();
    }
}
