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
import java.util.NoSuchElementException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.TimeUnit;

/**
 * The settlement service's consumer (step 3): reads settled bets and pays them in per-player
 * lanes, so one player's slow payout doesn't hold up the others, and commits how far it has got
 * after every poll. Runs its poll loop on the thread that calls {@link #run()}, until
 * {@link #close()}.
 *
 * @see ConsumerRecord#offset()
 * @see OffsetAndMetadata
 * @see Consumer#commitAsync(Map, org.apache.kafka.clients.consumer.OffsetCommitCallback)
 * @see java.util.concurrent.ConcurrentSkipListSet
 */
public class LaneSettlementConsumer implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LaneSettlementConsumer.class);

    private final Consumer<String, BetSettled> consumer;
    private final String topic;
    private final SettlementService settlements;
    private final PlayerLanes lanes = new PlayerLanes(8);
    // per partition, the highest offset whose payout has finished; written by the lanes
    private final Map<TopicPartition, Long> highestPaid = new ConcurrentHashMap<>();
    // per partition, the offsets handed to a lane and not yet paid; added by the polling thread, removed by the lanes
    private final Map<TopicPartition, ConcurrentSkipListSet<Long>> inFlightOffsets = new ConcurrentHashMap<>();
    private Map<TopicPartition, OffsetAndMetadata> lastCommitted = Map.of();

    public LaneSettlementConsumer(Consumer<String, BetSettled> consumer, String topic,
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
                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());

                    // What the consumer has to know, per partition, is which offsets are still running.
                    inFlightOffsets.computeIfAbsent(partition, k -> new ConcurrentSkipListSet<>())
                            .add(record.offset());

                    lanes.execute(record.key(), () -> {
                        settlements.settle(record.value());
                        highestPaid.merge(partition, record.offset(), Math::max);

                        // The lane knows when the payout is done, so it removes the offset when done.
                        inFlightOffsets.computeIfPresent(partition, (k, set) -> {
                            set.remove(record.offset());
                            return set;
                        });
                    });
                }
                commitProgress();
            }
        } catch (WakeupException e) {
            // close() was called: let the lanes finish, then save how far they got
            try {
                lanes.shutdownAndWait(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            consumer.commitSync(offsetsToCommit());
        } finally {
            consumer.close();
        }
    }

    /** Stops the poll loop; the thread running {@link #run()} then finishes the lanes and closes. */
    @Override
    public void close() {
        consumer.wakeup();
    }

    private void commitProgress() {
        Map<TopicPartition, OffsetAndMetadata> offsets = offsetsToCommit();
        if (!offsets.equals(lastCommitted)) {
            consumer.commitAsync(offsets, (committed, error) -> {
                if (error != null) {
                    log.warn("Commit of {} failed; a later commit covers it", committed, error);
                }
            });
            lastCommitted = offsets;
        }
    }

    /** Per partition, the offset to commit: the next record the group should read after a restart. */
    private Map<TopicPartition, OffsetAndMetadata> offsetsToCommit() {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();

        // If there are offsets in flight, the lowest one is the safe offset to commit.
        inFlightOffsets.forEach((partition, inFlight) -> {
            Long lowest;
            try {
                lowest = inFlight.first();
            } catch (NoSuchElementException e) {
                lowest = null;
            }
            if (lowest != null) {
                offsets.put(partition, new OffsetAndMetadata(lowest));
            }
        });

        // With nothing in flight, it is the last offset handed out, plus one
        highestPaid.forEach((partition, offset) -> offsets.putIfAbsent(partition, new OffsetAndMetadata(offset + 1)));

        return offsets;
    }
}
