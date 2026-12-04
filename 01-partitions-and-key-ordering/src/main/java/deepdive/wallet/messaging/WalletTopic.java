package deepdive.wallet.messaging;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Operations on the wallet topic, run by the platform team's tooling. The wallet service reads
 * the topic in the consumer group named here.
 *
 * @see Admin#listConsumerGroupOffsets(String)
 * @see Admin#describeTopics(java.util.Collection)
 * @see Admin#listOffsets(Map)
 * @see Admin#createPartitions(Map)
 */
public class WalletTopic {

    private final Admin admin;
    private final String topic;
    private final String consumerGroup;

    public WalletTopic(Admin admin, String topic, String consumerGroup) {
        this.admin = admin;
        this.topic = topic;
        this.consumerGroup = consumerGroup;
    }

    /**
     * Raises the topic's partition count, so more wallet consumers can share the load, but only
     * when that can't put a player's events out of order.
     *
     * @return true if the topic was scaled out; false, with the topic unchanged, if scaling out
     *         now could put a player's events out of order
     */
    public boolean scaleOut(int partitions) {
        try {
            if (isCaughtUp()) {
                admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(partitions))).all().get();
                return true;
            }
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not scale out " + topic, e.getCause());
        }
    }

    // Get the consumer group's committed offsets for all partitions in one topic
    private Map<TopicPartition, Long> getCommittedOffsets() throws ExecutionException, InterruptedException {
        return admin.listConsumerGroupOffsets(consumerGroup)
                .partitionsToOffsetAndMetadata().get()
                .entrySet()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, it -> it.getValue().offset()));
    }

    // Get the current partition offset (from the kafka cluster) for a single topic
    private Map<TopicPartition, Long> getEndOffset() throws ExecutionException, InterruptedException {

        final Map<TopicPartition, OffsetSpec> existingPartitionOffsets = admin.describeTopics(List.of(topic))
                .allTopicNames().get().get(topic)
                .partitions().stream()
                .map(partition -> new TopicPartition(topic, partition.partition()))
                .collect(Collectors.toMap(it -> it, it -> OffsetSpec.latest()));

        return admin.listOffsets(existingPartitionOffsets).all().get()
                .entrySet()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, it -> it.getValue().offset()));
    }

    private Map<TopicPartition, Long> topicConsumerGroupLag() throws ExecutionException, InterruptedException {
        final Map<TopicPartition, Long> partitionOffsets = getEndOffset();
        final Map<TopicPartition, Long> consumerGroupOffsets = getCommittedOffsets();

        return partitionOffsets.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey,
                        it -> it.getValue() - consumerGroupOffsets.getOrDefault(it.getKey(), 0L)));
    }

    private boolean isCaughtUp() throws ExecutionException, InterruptedException {
        return topicConsumerGroupLag().entrySet()
                .stream().allMatch(it -> it.getValue() == 0);
    }

}
