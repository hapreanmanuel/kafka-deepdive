package deepdive.settlement.messaging;

import deepdive.settlement.model.BetSettled;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The settlement service's consumer (step 2): reads settled bets, pays every bet a poll returned
 * on the polling thread, then commits the position before polling again. Runs its poll loop on
 * the thread that calls {@link #run()}, until {@link #close()}.
 *
 * @see ConsumerConfig#MAX_POLL_RECORDS_CONFIG
 * @see ConsumerConfig#MAX_POLL_INTERVAL_MS_CONFIG
 * @see CommitFailedException
 */
public class PollBatchSettlementConsumer implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PollBatchSettlementConsumer.class);

    private final Consumer<String, BetSettled> consumer;
    private final String topic;
    private final SettlementService settlements;

    public PollBatchSettlementConsumer(Consumer<String, BetSettled> consumer, String topic,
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
                    try {
                        consumer.commitSync();
                    } catch (CommitFailedException e) {
                        // at least once: the batch is read again and paid again
                        log.warn("Commit after {} payouts failed; the batch will be read again", records.count(), e);
                    }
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
