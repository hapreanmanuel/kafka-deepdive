package deepdive.settlement.messaging;

import deepdive.settlement.model.BetSettled;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The settlement service's consumer (step 2): reads settled bets, pays each one on the polling
 * thread, and commits its position itself every few payouts. Runs its poll loop on the thread
 * that calls {@link #run()}, until {@link #close()}.
 *
 * @see Consumer#commitAsync(Map, org.apache.kafka.clients.consumer.OffsetCommitCallback)
 * @see Consumer#commitSync(Map)
 * @see Consumer#wakeup()
 */
public class BatchCommitSettlementConsumer implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BatchCommitSettlementConsumer.class);

    /** Payouts between two commits: one commit round trip for every ten payouts, not every one. */
    static final int COMMIT_EVERY = 10;

    private final Consumer<String, BetSettled> consumer;
    private final String topic;
    private final SettlementService settlements;
    // per partition, the offset of the next record to read: the last one paid, plus one
    private final Map<TopicPartition, OffsetAndMetadata> paid = new HashMap<>();
    private int paidSinceCommit;

    public BatchCommitSettlementConsumer(Consumer<String, BetSettled> consumer, String topic,
                                         SettlementService settlements) {
        this.consumer = consumer;
        this.topic = topic;
        this.settlements = settlements;
    }

    /** The settings this consumer is created with. */
    public static Map<String, Object> settings(String bootstrapServers, String groupId) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                // the position is committed by this class, after the payouts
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
                    paid.put(new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                    if (++paidSinceCommit >= COMMIT_EVERY) {
                        // doesn't wait for the broker's answer: the next payouts go on meanwhile
                        consumer.commitAsync(Map.copyOf(paid), (offsets, error) -> {
                            if (error != null) {
                                log.warn("Commit of {} failed; a later commit covers it", offsets, error);
                            }
                        });
                        paidSinceCommit = 0;
                    }
                }
            }
        } catch (WakeupException e) {
            // close() was called
            consumer.commitSync();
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
