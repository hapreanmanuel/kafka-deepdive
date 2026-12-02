package deepdive.wallet;

import deepdive.kafka.DeepdiveKafka;
import deepdive.wallet.TopicReplay.Outcome;
import deepdive.wallet.messaging.WalletEventPublisher;
import deepdive.wallet.model.WalletEvent;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

class Step1KeyOrderingTest {

    private static final Logger log = LoggerFactory.getLogger(Step1KeyOrderingTest.class);

    @Test
    void everyPlayersEventsApplyInOrderWhicheverPartitionIsConsumedFirst() {
        // Given a wallet topic with three partitions
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        DeepdiveKafka.createTopic(topic, 3);
        List<String> players = WalletDay.players(8);

        // When a session of play for eight players is published, in the order it happened
        try (WalletEventPublisher publisher = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
            WalletDay.wholeDay(players).forEach(publisher::publish);
        }

        // Then the wallet applies every player's events, whichever partition is consumed first
        Map<Integer, List<WalletEvent>> partitions = TopicReplay.read(topic);
        partitions.forEach((p, events) -> log.info("Partition {}: {} records", p, events.size()));
        players.forEach(player -> log.info("{} is in partitions {}", player,
                TopicReplay.partitionsOf(player, partitions)));

        List<Outcome> outcomes = TopicReplay.everyOrder(partitions);
        List<Outcome> rejecting = outcomes.stream().filter(Outcome::rejectedAny).toList();
        log.info("Partition orders replayed: {}, with rejected events: {}", outcomes.size(), rejecting.size());

        if (!rejecting.isEmpty()) {
            Outcome example = rejecting.getFirst();
            String player = example.firstRejection().event().playerId();
            fail(String.format("In %d of %d orders a consumer group could process the partitions in, the"
                            + " wallet rejected a player's own events. Partitions in order %s: %s rejected"
                            + " (%s). %s's events were spread over partitions %s, and Kafka keeps order only"
                            + " within one partition. Look at what decides which partition a record goes to.",
                    rejecting.size(), outcomes.size(), example.partitionOrder(),
                    example.firstRejection().event(), example.firstRejection().reason(), player,
                    TopicReplay.partitionsOf(player, partitions)));
        }
        for (Outcome outcome : outcomes) {
            for (String player : players) {
                assertEquals(WalletDay.FINAL_BALANCE, outcome.wallet().balanceOf(player),
                        player + "'s balance after partitions in order " + outcome.partitionOrder());
            }
        }
    }
}
