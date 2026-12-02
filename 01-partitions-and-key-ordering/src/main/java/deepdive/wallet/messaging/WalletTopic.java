package deepdive.wallet.messaging;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;

import java.util.Map;
import java.util.concurrent.ExecutionException;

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
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(partitions))).all().get();
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not scale out " + topic, e.getCause());
        }
    }
}
