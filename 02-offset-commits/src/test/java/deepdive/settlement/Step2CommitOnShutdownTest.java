package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.BatchCommitSettlementConsumer;
import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Step2CommitOnShutdownTest {

    private static final Logger log = LoggerFactory.getLogger(Step2CommitOnShutdownTest.class);

    @Test
    void aDeployAfterEveryBetIsPaidPaysNoBetTwice() throws Exception {
        // Given a settlement topic with one partition, holding 25 settled bets
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        Settlements.publish(topic, Settlements.bets(1, 25, "player-1"));
        PayoutRepository payouts = new PayoutRepository();

        // and the settlement service has paid all of them
        try (Running before = start(topic, group, new SettlementService(payouts))) {
            await().atMost(Duration.ofSeconds(30)).until(() -> payouts.payoutCount() == 25);

            // When a deploy stops it cleanly, and the new version starts
        }
        long committedAfterDeploy = GroupOffsets.committed(group, topic);
        log.info("After the deploy's shutdown: {} payouts, committed offset {}", payouts.payoutCount(),
                committedAfterDeploy);
        try (Running after = start(topic, group, new SettlementService(payouts))) {
            // and the next bet is settled
            BetSettled next = Settlements.bets(26, 1, "player-1").getFirst();
            Settlements.publish(topic, List.of(next));
            await().atMost(Duration.ofSeconds(30)).until(() -> payouts.payoutsFor(next.betId()) > 0);
        }

        // Then no bet was paid twice
        List<String> twice = payouts.paidMoreThanOnce();
        long committedAtEnd = GroupOffsets.committed(group, topic);
        log.info("After the new version stopped: {} payouts for 26 bets, paid more than once {}, committed offset {}",
                payouts.payoutCount(), twice, committedAtEnd);
        assertTrue(twice.isEmpty(), String.format("The deploy paid %d bets twice: %s. The old version had paid all 25"
                        + " and stopped cleanly, yet the group's committed offset stood at %d, so the new version"
                        + " paid them again. Look at what the consumer saves on its way out.",
                twice.size(), twice, committedAfterDeploy));
        assertEquals(26, committedAtEnd, "The group's committed offset after the new version paid bet-26 and"
                + " stopped: the next deploy would pay again whatever lies before it");
    }

    @Test
    void aCrashBetweenTwoCommitsLeavesNoBetUnpaid() throws Exception {
        // Given a settlement topic with one partition, holding 25 settled bets
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        List<BetSettled> bets = Settlements.bets(1, 25, "player-1");
        Settlements.publish(topic, bets);

        // and a settlement service whose process is killed right after the 15th payout
        PayoutRepository payouts = new PayoutRepository();
        Crash crash = new Crash();
        SettlementService dying = CrashingSettlements.crashAfter(15, 0, payouts, crash);

        // When the service runs until the crash
        try (Running first = Running.start(new BatchCommitSettlementConsumer(
                crash.wrap(new KafkaConsumer<>(BatchCommitSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group))),
                topic, dying))) {
            await().atMost(Duration.ofSeconds(30)).until(crash::happened);
            assertTrue(crash.awaitLeft(30, TimeUnit.SECONDS), "The crashed consumer never called Kafka again");
        }
        long committedAtCrash = GroupOffsets.committed(group, topic);
        int paidBeforeCrash = payouts.payoutCount();

        // and a new instance takes over, until the next bet is paid
        try (Running second = start(topic, group, new SettlementService(payouts))) {
            BetSettled next = Settlements.bets(26, 1, "player-1").getFirst();
            Settlements.publish(topic, List.of(next));
            await().atMost(Duration.ofSeconds(30)).until(() -> payouts.payoutsFor(next.betId()) > 0);
        }

        // Then every bet is paid
        List<String> unpaid = bets.stream().map(BetSettled::betId).filter(bet -> payouts.payoutsFor(bet) == 0).toList();
        List<String> twice = payouts.paidMoreThanOnce();
        log.info("Crash after {} payouts with committed offset {}; after the restart: unpaid {}, paid twice {} ({})",
                paidBeforeCrash, committedAtCrash, unpaid, twice.size(), twice);
        assertTrue(unpaid.isEmpty(), String.format("%d bets were never paid after the crash: %s. The group's committed"
                        + " offset stood at %d when only %d bets were paid: it got ahead of the payouts.",
                unpaid.size(), unpaid, committedAtCrash, paidBeforeCrash));
    }

    private static Running start(String topic, String group, SettlementService settlements) {
        return Running.start(new BatchCommitSettlementConsumer(
                new KafkaConsumer<>(BatchCommitSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group)),
                topic, settlements));
    }
}
