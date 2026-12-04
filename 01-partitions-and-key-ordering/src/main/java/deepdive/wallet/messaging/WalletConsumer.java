package deepdive.wallet.messaging;

import deepdive.wallet.model.WalletEvent;
import deepdive.wallet.service.WalletService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/**
 * Reads the wallet topic and applies each event to the wallet. Runs its poll loop on the thread
 * that calls {@link #run()}, until {@link #close()}. Offsets are committed automatically, which is
 * a topic of its own (offset-commits).
 *
 * @see ConsumerRecord#key()
 * @see Executors#newSingleThreadExecutor()
 */
public class WalletConsumer implements Runnable, AutoCloseable {

    private static final int THREADS = 8;

    private final KafkaConsumer<String, WalletEvent> consumer;
    private final String topic;
    private final WalletService wallet;
    // events are applied in parallel across players, in order per player, so the wallet keeps up at peak hours
    private final KeyedExecutor workers = new KeyedExecutor(THREADS);

    public WalletConsumer(String bootstrapServers, String topic, String groupId, WalletService wallet) {
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, WalletEventDeserializer.class));
        this.topic = topic;
        this.wallet = wallet;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic));
            while (true) {
                // polls and waits at most 100 ms
                ConsumerRecords<String, WalletEvent> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, WalletEvent> record : records) {
                    // keyed by playerId, so that all events for one player run on the same thread
                    workers.submit(record.value().playerId(), () -> wallet.apply(record.value()));
                }
            }
        } catch (WakeupException e) {
            // close() was called
        } finally {
            consumer.close();
        }
    }

    /**
     * Stops the poll loop and waits until every event already handed to a worker thread is applied.
     */
    @Override
    public void close() throws InterruptedException {
        consumer.wakeup();
        workers.shutdown();
        workers.awaitTermination(10, TimeUnit.SECONDS);
    }

    private static final class KeyedExecutor {

        private final List<ExecutorService> executors;

        public KeyedExecutor(int stripes) {
            this.executors = IntStream.range(0, stripes)
                    .mapToObj(i -> Executors.newSingleThreadExecutor())
                    .toList();
        }

        public void submit(String key, Runnable task) {
            int index = Math.floorMod(key.hashCode(), executors.size());

            executors.get(index).execute(task);
        }

        public void shutdown() {
            executors.forEach(ExecutorService::shutdown);
        }

        public void awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            long deadline = System.nanoTime() + unit.toNanos(timeout);
            for (ExecutorService executor : executors) {
                executor.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            }
        }
    }

}
