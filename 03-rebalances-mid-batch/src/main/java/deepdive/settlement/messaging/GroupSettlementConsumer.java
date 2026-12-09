package deepdive.settlement.messaging;

import deepdive.settlement.model.BetSettled;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The settlement service's consumer (step 3): one of several instances sharing the topic's
 * partitions as one consumer group. Pays every bet a poll returned on the polling thread, then
 * commits the position before polling again. Runs its poll loop on the thread that calls
 * {@link #run()}, until {@link #close()}.
 *
 * @see ConsumerConfig#PARTITION_ASSIGNMENT_STRATEGY_CONFIG
 * @see org.apache.kafka.clients.consumer.CooperativeStickyAssignor
 * @see ConsumerConfig#GROUP_PROTOCOL_CONFIG
 * @see ConsumerConfig#GROUP_INSTANCE_ID_CONFIG
 */
public class GroupSettlementConsumer implements Runnable, AutoCloseable {

    private final Consumer<String, BetSettled> consumer;
    private final String topic;
    private final SettlementService settlements;

    public GroupSettlementConsumer(Consumer<String, BetSettled> consumer, String topic,
                                   SettlementService settlements) {
        this.consumer = consumer;
        this.topic = topic;
        this.settlements = settlements;
    }

    /**
     * The settings this consumer is created with. {@code instance} names this instance of the
     * service, the way a pod name does: it stays the same when the instance restarts, and no two
     * running instances share it.
     */
    public static Map<String, Object> settings(String bootstrapServers, String groupId, String instance) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.CLIENT_ID_CONFIG, "settlement-" + instance,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                // the position is committed by this class, after each poll's payouts
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, BetSettledDeserializer.class);
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<String, BetSettled> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, BetSettled> record : records) {
                    settlements.settle(record.value());
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            // close() was called; every batch was committed after its payouts
        } finally {
            consumer.close();
        }
    }

    /** Stops the poll loop; the thread running {@link #run()} then closes the consumer. */
    @Override
    public void close() {
        consumer.wakeup();
    }
}
