package deepdive.wallet;

import deepdive.kafka.DeepdiveKafka;
import deepdive.wallet.messaging.WalletEventDeserializer;
import deepdive.wallet.model.Rejection;
import deepdive.wallet.model.WalletEvent;
import deepdive.wallet.service.WalletService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Reads a topic partition by partition, and replays it into a wallet in every order a consumer
 * group could legally deliver it.
 *
 * <p>Kafka promises order only within a partition. Consumers in a group each own some
 * partitions and run at their own pace, so one partition may be fully processed before another
 * has started. Playing the partitions one after another, in every possible order, covers the
 * extremes of what a group can do.
 */
final class TopicReplay {

    private TopicReplay() {
    }

    /** One replay: the order the partitions were delivered in, and the wallet after it. */
    record Outcome(List<Integer> partitionOrder, WalletService wallet) {
        boolean rejectedAny() {
            return !wallet.rejections().isEmpty();
        }

        Rejection firstRejection() {
            return wallet.rejections().getFirst();
        }
    }

    /** Every partition of the topic, from its first record to its last, in offset order. */
    static Map<Integer, List<WalletEvent>> read(String topic) {
        Map<Integer, List<WalletEvent>> partitions = new TreeMap<>();
        try (KafkaConsumer<String, WalletEvent> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, DeepdiveKafka.bootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, WalletEventDeserializer.class))) {
            List<TopicPartition> assigned = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(topic)) {
                assigned.add(new TopicPartition(topic, info.partition()));
                partitions.put(info.partition(), new ArrayList<>());
            }
            consumer.assign(assigned);
            consumer.seekToBeginning(assigned);
            Map<TopicPartition, Long> ends = consumer.endOffsets(assigned);
            while (assigned.stream().anyMatch(tp -> consumer.position(tp) < ends.get(tp))) {
                for (ConsumerRecord<String, WalletEvent> record : consumer.poll(Duration.ofMillis(200))) {
                    partitions.get(record.partition()).add(record.value());
                }
            }
        }
        return partitions;
    }

    /** Replays the partitions one after another, in every possible order, each into a new wallet. */
    static List<Outcome> everyOrder(Map<Integer, List<WalletEvent>> partitions) {
        List<Outcome> outcomes = new ArrayList<>();
        for (List<Integer> order : permutations(new ArrayList<>(partitions.keySet()))) {
            WalletService wallet = new WalletService();
            order.forEach(p -> partitions.get(p).forEach(wallet::apply));
            outcomes.add(new Outcome(order, wallet));
        }
        return outcomes;
    }

    /** The partitions a player's events landed in. */
    static Set<Integer> partitionsOf(String player, Map<Integer, List<WalletEvent>> partitions) {
        Set<Integer> found = new TreeSet<>();
        partitions.forEach((p, events) -> {
            if (events.stream().anyMatch(e -> e.playerId().equals(player))) {
                found.add(p);
            }
        });
        return found;
    }

    private static List<List<Integer>> permutations(List<Integer> items) {
        if (items.isEmpty()) {
            return List.of(List.of());
        }
        List<List<Integer>> result = new ArrayList<>();
        for (Integer first : items) {
            List<Integer> rest = new ArrayList<>(items);
            rest.remove(first);
            for (List<Integer> tail : permutations(rest)) {
                List<Integer> order = new ArrayList<>();
                order.add(first);
                order.addAll(tail);
                result.add(order);
            }
        }
        return result;
    }
}
