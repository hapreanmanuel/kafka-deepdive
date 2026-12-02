package deepdive.wallet;

import deepdive.kafka.DeepdiveKafka;
import deepdive.wallet.messaging.WalletConsumer;
import deepdive.wallet.messaging.WalletEventPublisher;
import deepdive.wallet.model.BetPlaced;
import deepdive.wallet.model.BetSettled;
import deepdive.wallet.model.Deposited;
import deepdive.wallet.model.WalletEvent;
import deepdive.wallet.service.WalletService;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

class Step3ParallelProcessingTest {

    private static final Logger log = LoggerFactory.getLogger(Step3ParallelProcessingTest.class);

    @Test
    void aSlowSettlementIsAppliedBeforeThePlayersNextBet() throws Exception {
        // Given a wallet topic with one partition, holding one player's session in order:
        // deposit 10.00, bet 10.00, win 30.00, bet 25.00
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        DeepdiveKafka.createTopic(topic, 1);
        List<WalletEvent> session = List.of(
                new Deposited(WalletDay.id(), "player-1", 1000),
                new BetPlaced(WalletDay.id(), "player-1", "bet-1", 1000),
                new BetSettled(WalletDay.id(), "player-1", "bet-1", 3000),
                new BetPlaced(WalletDay.id(), "player-1", "bet-2", 2500));
        publish(topic, session);

        // and a wallet whose settlements are slow, as when its database is busy
        WalletService wallet = spy(new WalletService());
        doAnswer(call -> {
            Thread.sleep(1000);
            return call.callRealMethod();
        }).when(wallet).apply(argThat(e -> e instanceof BetSettled));

        // When the wallet consumer applies the topic
        try (Running consumer = Running.start(topic, wallet)) {
            await().atMost(Duration.ofSeconds(30)).until(() -> wallet.appliedCount() == session.size());
        }

        // Then the second bet sees the win
        log.info("Applied: {}, rejected: {}, balance: {}", wallet.appliedCount(), wallet.rejections(),
                wallet.balanceOf("player-1"));
        assertTrue(wallet.rejections().isEmpty(), String.format("The wallet rejected %s while the player's"
                + " win of 30.00 was still being applied: an event overtook the one before it, although both"
                + " came from the same partition in order. Look at what happens to that order after poll()"
                + " returns.", wallet.rejections()));
        assertEquals(500, wallet.balanceOf("player-1"), "player-1's balance");
    }

    @Test
    void aSlowSettlementForOnePlayerDoesNotHoldUpAnotherPlayer() throws Exception {
        // Given a wallet topic with one partition: a high roller's session, then another player's
        String topic = DeepdiveKafka.uniqueName("wallet-events");
        DeepdiveKafka.createTopic(topic, 1);
        publish(topic, List.of(
                new Deposited(WalletDay.id(), "player-whale", 1000),
                new BetPlaced(WalletDay.id(), "player-whale", "whale-bet", 1000),
                new BetSettled(WalletDay.id(), "player-whale", "whale-bet", 500_000),
                new Deposited(WalletDay.id(), "player-minnow", 1000),
                new BetPlaced(WalletDay.id(), "player-minnow", "minnow-bet", 1000),
                new BetSettled(WalletDay.id(), "player-minnow", "minnow-bet", 2000)));

        // and a wallet where the high roller's big win takes five seconds, held for a manual check
        CountDownLatch slowSettlementStarted = new CountDownLatch(1);
        WalletService wallet = spy(new WalletService());
        doAnswer(call -> {
            slowSettlementStarted.countDown();
            Thread.sleep(5000);
            return call.callRealMethod();
        }).when(wallet).apply(argThat(e -> e instanceof BetSettled s && s.playerId().equals("player-whale")));

        // When the wallet consumer applies the topic
        try (Running consumer = Running.start(topic, wallet)) {
            assertTrue(slowSettlementStarted.await(30, TimeUnit.SECONDS), "The high roller's win was never applied");
            long started = System.nanoTime();

            // Then the other player's session is applied while the high roller's win is still held
            boolean minnowDone = waitUntil(() -> wallet.balanceOf("player-minnow") == 2000, Duration.ofSeconds(2));
            long waitedMillis = (System.nanoTime() - started) / 1_000_000;
            log.info("player-minnow done: {}, after {} ms of the high roller's 5000 ms settlement; balance {};"
                    + " rejected: {}", minnowDone, waitedMillis, wallet.balanceOf("player-minnow"), wallet.rejections());
            assertTrue(wallet.rejections().isEmpty(), "The wallet rejected " + wallet.rejections()
                    + ": a player's event overtook the one before it. Each player's own order still has to hold.");
            assertTrue(minnowDone, "player-minnow's deposit, bet and win waited behind another player's slow"
                    + " settlement: one player's slow event holds up every player after it. The order that matters"
                    + " is each player's own; look at which events really have to wait for which.");
            await().atMost(Duration.ofSeconds(30)).until(() -> wallet.appliedCount() == 6);
        }
        assertTrue(wallet.rejections().isEmpty(), "Rejected: " + wallet.rejections());
        assertEquals(500_000, wallet.balanceOf("player-whale"), "player-whale's balance");
    }

    private static void publish(String topic, List<WalletEvent> events) {
        try (WalletEventPublisher publisher = new WalletEventPublisher(DeepdiveKafka.bootstrapServers(), topic)) {
            events.forEach(publisher::publish);
        }
    }

    private static boolean waitUntil(java.util.function.BooleanSupplier condition, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return false;
    }

    /** The wallet consumer running its poll loop on a thread of its own, closed after the test. */
    private record Running(WalletConsumer consumer, ExecutorService thread) implements AutoCloseable {

        static Running start(String topic, WalletService wallet) {
            WalletConsumer consumer = new WalletConsumer(DeepdiveKafka.bootstrapServers(), topic,
                    DeepdiveKafka.uniqueName("wallet"), wallet);
            ExecutorService thread = Executors.newSingleThreadExecutor();
            thread.submit(consumer);
            return new Running(consumer, thread);
        }

        @Override
        public void close() throws InterruptedException {
            consumer.close();
            thread.shutdown();
            thread.awaitTermination(15, TimeUnit.SECONDS);
        }
    }
}
