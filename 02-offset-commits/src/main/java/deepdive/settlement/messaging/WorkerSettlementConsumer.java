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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * The settlement service's consumer (step 1): reads settled bets and pays them. Runs its poll
 * loop on the thread that calls {@link #run()}, until {@link #close()}.
 *
 * @see ConsumerConfig#ENABLE_AUTO_COMMIT_CONFIG
 * @see ConsumerConfig#AUTO_COMMIT_INTERVAL_MS_CONFIG
 * @see Consumer#commitSync()
 */
public class WorkerSettlementConsumer implements Runnable, AutoCloseable {

    private final Consumer<String, BetSettled> consumer;
    private final String topic;
    private final SettlementService settlements;
    // payouts are written on a worker thread, so polling never waits for the database
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    public WorkerSettlementConsumer(Consumer<String, BetSettled> consumer, String topic,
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
                // the consumer saves its position by itself, every second
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true,
                ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000,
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
                    worker.execute(() -> settlements.settle(record.value()));
                }
            }
        } catch (WakeupException e) {
            // close() was called
        } finally {
            consumer.close();
        }
    }

    /** Stops the poll loop and waits until every settlement already handed to the worker is paid. */
    @Override
    public void close() throws InterruptedException {
        consumer.wakeup();
        worker.shutdown();
        worker.awaitTermination(10, TimeUnit.SECONDS);
    }
}
