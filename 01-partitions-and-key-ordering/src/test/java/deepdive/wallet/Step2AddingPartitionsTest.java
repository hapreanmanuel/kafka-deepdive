package deepdive.wallet;

import deepdive.kafka.DeepdiveKafka;
import deepdive.wallet.TopicReplay.Outcome;
import deepdive.wallet.messaging.WalletEventPublisher;
import deepdive.wallet.messaging.WalletTopic;
import deepdive.wallet.model.WalletEvent;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class Step2AddingPartitionsTest {

    private static final Logger log = LoggerFactory.getLogger(Step2AddingPartitionsTest.class);

    @Test
    void scalingOutWhileTheWalletIsBehindKeepsEveryPlayersEventsInOrder() throws Exception {
        // Given a wallet topic with three partitions, and the morning's play published to it
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        String group = DeepdiveKafka.uniqueName("wallet");
        DeepdiveKafka.createTopic(topic, 3);
        List<String> players = WalletDay.players(8);
        try (Admin admin = DeepdiveKafka.admin()) {
            try (WalletEventPublisher morningServer = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
                WalletDay.morning(players).forEach(morningServer::publish);
            }
            Map<Integer, List<WalletEvent>> morning = TopicReplay.read(topic);

            // and the wallet service behind: its consumer group hasn't applied any of it yet
            commitGroupOffsets(admin, group, topic, OffsetSpec.earliest());

            // When the platform team scales the topic out to six partitions, and play goes on on a
            // game server started after it (a running producer sees new partitions only when it
            // refreshes its metadata, every five minutes by default)
            boolean scaled = new WalletTopic(admin, topic, group).scaleOut(6);
            try (WalletEventPublisher eveningServer = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
                WalletDay.evening(players).forEach(eveningServer::publish);
            }

            // Then the wallet applies every player's events, whichever partition is consumed first
            Map<Integer, List<WalletEvent>> partitions = TopicReplay.read(topic);
            log.info("Scaled out: {}; partitions now: {}", scaled, partitions.size());
            players.forEach(player -> log.info("{}: morning in partitions {}, whole day in {}", player,
                    TopicReplay.partitionsOf(player, morning), TopicReplay.partitionsOf(player, partitions)));

            List<Outcome> outcomes = TopicReplay.everyOrder(partitions);
            List<Outcome> rejecting = outcomes.stream().filter(Outcome::rejectedAny).toList();
            log.info("Partition orders replayed: {}, with rejected events: {}", outcomes.size(), rejecting.size());

            if (!rejecting.isEmpty()) {
                Outcome example = rejecting.getFirst();
                String player = example.firstRejection().event().playerId();
                fail(String.format("In %d of %d delivery orders the wallet rejected a player's own events."
                                + " Partitions in order %s: %s rejected (%s). %s's morning went to partitions %s"
                                + " and the whole day to %s: the partition count changed while the wallet still"
                                + " had the morning to apply. Look at how far behind the wallet's consumer group"
                                + " is before changing the partition count.",
                        rejecting.size(), outcomes.size(), example.partitionOrder(),
                        example.firstRejection().event(), example.firstRejection().reason(), player,
                        TopicReplay.partitionsOf(player, morning), TopicReplay.partitionsOf(player, partitions)));
            }
        }
    }

    @Test
    void scalingOutWhileOnePartitionWasNeverProcessedLeavesTheTopicAsItIs() throws Exception {
        // Given a wallet topic with three partitions, and the morning's play published to it
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        String group = DeepdiveKafka.uniqueName("wallet");
        DeepdiveKafka.createTopic(topic, 3);
        try (Admin admin = DeepdiveKafka.admin();
             WalletEventPublisher publisher = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
            WalletDay.morning(WalletDay.players(8)).forEach(publisher::publish);

            // and the wallet service caught up everywhere except the busiest partition, where its
            // consumer group has never committed: those events are still to be applied
            Map<TopicPartition, Long> ends = endOffsets(admin, topic);
            TopicPartition untouched = ends.entrySet().stream()
                    .max(Map.Entry.comparingByValue()).orElseThrow().getKey();
            Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
            ends.forEach((tp, end) -> {
                if (!tp.equals(untouched)) {
                    offsets.put(tp, new OffsetAndMetadata(end));
                }
            });
            admin.alterConsumerGroupOffsets(group, offsets).all().get();
            log.info("Group {} committed offsets: {}; never committed in {}, which holds {} events",
                    group, offsets, untouched, ends.get(untouched));

            // When the platform team scales the topic out to six partitions
            boolean scaled = new WalletTopic(admin, topic, group).scaleOut(6);

            // Then the topic keeps its three partitions
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get()
                    .get(topic).partitions().size();
            log.info("Scaled out: {}; partitions now: {}", scaled, partitions);
            assertFalse(scaled, String.format("The topic was scaled out although the wallet had never"
                    + " applied the %d events in %s: those players' next events would land in other"
                    + " partitions while these still wait. Look at what the group's committed offsets"
                    + " say about a partition it never committed in.", ends.get(untouched), untouched));
            assertEquals(3, partitions, "Partitions after a refused scale-out");
        }
    }

    @Test
    void scalingOutOnceTheWalletHasCaughtUpRaisesThePartitionCount() throws Exception {
        // Given a wallet topic with three partitions, and the morning's play published to it
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        String group = DeepdiveKafka.uniqueName("wallet");
        DeepdiveKafka.createTopic(topic, 3);
        try (Admin admin = DeepdiveKafka.admin();
             WalletEventPublisher publisher = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
            WalletDay.morning(WalletDay.players(8)).forEach(publisher::publish);

            // and the wallet service caught up: its consumer group has applied all of it
            commitGroupOffsets(admin, group, topic, OffsetSpec.latest());

            // When the platform team scales the topic out to six partitions
            boolean scaled = new WalletTopic(admin, topic, group).scaleOut(6);

            // Then the topic has six partitions
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get()
                    .get(topic).partitions().size();
            log.info("Scaled out: {}; partitions now: {}", scaled, partitions);
            assertTrue(scaled, "The scale-out was refused although the wallet had applied every event:"
                    + " with nothing left to apply, no player's events can be split, and the wallet stays"
                    + " short of consumers at peak hours.");
            assertEquals(6, partitions, "Partitions after a scale-out reported as done");
        }
    }

    /** The end offset of every partition of the topic. */
    private static Map<TopicPartition, Long> endOffsets(Admin admin, String topic)
            throws ExecutionException, InterruptedException {
        int count = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (int p = 0; p < count; p++) {
            request.put(new TopicPartition(topic, p), OffsetSpec.latest());
        }
        Map<TopicPartition, Long> ends = new HashMap<>();
        admin.listOffsets(request).all().get().forEach((tp, info) -> ends.put(tp, info.offset()));
        return ends;
    }

    /** Sets the group's committed offset on every partition to its first or its last offset. */
    private static void commitGroupOffsets(Admin admin, String group, String topic, OffsetSpec spec)
            throws ExecutionException, InterruptedException {
        int count = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (int p = 0; p < count; p++) {
            request.put(new TopicPartition(topic, p), spec);
        }
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        admin.listOffsets(request).all().get()
                .forEach((tp, info) -> offsets.put(tp, new OffsetAndMetadata(info.offset())));
        admin.alterConsumerGroupOffsets(group, offsets).all().get();
        log.info("Group {} committed offsets: {}", group, offsets);
    }
}
