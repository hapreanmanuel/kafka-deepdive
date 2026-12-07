package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.WorkerSettlementConsumer;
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

class Step1AutoCommitTest {

    private static final Logger log = LoggerFactory.getLogger(Step1AutoCommitTest.class);

    @Test
    void aCrashWhilePayoutsAreStillQueuedLeavesNoBetUnpaid() throws Exception {
        // Given a settlement topic with one partition, holding 20 settled bets
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        List<BetSettled> bets = Settlements.bets(1, 20, "player-1");
        Settlements.publish(topic, bets);

        // and a settlement service whose database takes 200 ms per payout, and whose process is
        // killed right after the 10th payout
        PayoutRepository payouts = new PayoutRepository();
        Crash crash = new Crash();
        SettlementService dying = CrashingSettlements.crashAfter(10, 200, payouts, crash);

        // When the service runs until the crash
        try (Running first = Running.start(new WorkerSettlementConsumer(
                crash.wrap(new KafkaConsumer<>(WorkerSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group))),
                topic, dying))) {
            await().atMost(Duration.ofSeconds(30)).until(crash::happened);
            assertTrue(crash.awaitLeft(30, TimeUnit.SECONDS), "The crashed consumer never polled again");
        }
        long committedAtCrash = GroupOffsets.committed(group, topic);
        int paidBeforeCrash = payouts.payoutCount();
        log.info("At the crash: {} payouts made, committed offset {}", paidBeforeCrash, committedAtCrash);

        // and a new instance takes over, until the group has committed all 20
        try (Running second = Running.start(new WorkerSettlementConsumer(
                new KafkaConsumer<>(WorkerSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group)),
                topic, new SettlementService(payouts)))) {
            long restarted = GroupOffsets.awaitCommitted(group, topic, bets.size(), Duration.ofSeconds(30));
            assertEquals(bets.size(), restarted, "The group's committed offset after the new instance had read all 20"
                    + " bets: the next restart would start there and pay again whatever lies from it onwards");
        }

        // Then every bet is paid
        List<String> unpaid = bets.stream().map(BetSettled::betId).filter(bet -> payouts.payoutsFor(bet) == 0).toList();
        log.info("After the restart: {} payouts, unpaid {}, paid more than once {}", payouts.payoutCount(), unpaid,
                payouts.paidMoreThanOnce());
        assertTrue(unpaid.isEmpty(), String.format("%d bets were never paid: %s. When the process died, %d payouts"
                        + " were made, yet the group's committed offset already stood at %d, so the new instance"
                        + " started after the unpaid bets. Look at what the committed offset counted when the"
                        + " consumer died: the records it had read, or the bets it had paid.",
                unpaid.size(), unpaid, paidBeforeCrash, committedAtCrash));
    }
}
