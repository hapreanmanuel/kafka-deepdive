package deepdive.wallet;

import deepdive.wallet.model.BetPlaced;
import deepdive.wallet.model.BetSettled;
import deepdive.wallet.model.Deposited;
import deepdive.wallet.model.WalletEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * A short session of play, the same for every player: deposit 10.00, bet 10.00 and win 30.00,
 * bet 25.00 and lose it. Each player ends on 5.00, if the wallet sees their events in order.
 */
final class WalletDay {

    static final long FINAL_BALANCE = 500;

    private WalletDay() {
    }

    static List<String> players(int count) {
        List<String> players = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            players.add("player-" + i);
        }
        return players;
    }

    /** The first half of every player's session (deposit, first bet), players interleaved. */
    static List<WalletEvent> morning(List<String> players) {
        List<WalletEvent> events = new ArrayList<>();
        players.forEach(p -> events.add(new Deposited(id(), p, 1000)));
        players.forEach(p -> events.add(new BetPlaced(id(), p, p + "-bet-1", 1000)));
        return events;
    }

    /** The second half (the win, the second bet, the loss), players interleaved. */
    static List<WalletEvent> evening(List<String> players) {
        List<WalletEvent> events = new ArrayList<>();
        players.forEach(p -> events.add(new BetSettled(id(), p, p + "-bet-1", 3000)));
        players.forEach(p -> events.add(new BetPlaced(id(), p, p + "-bet-2", 2500)));
        players.forEach(p -> events.add(new BetSettled(id(), p, p + "-bet-2", 0)));
        return events;
    }

    static List<WalletEvent> wholeDay(List<String> players) {
        List<WalletEvent> events = new ArrayList<>(morning(players));
        events.addAll(evening(players));
        return events;
    }

    static String id() {
        return UUID.randomUUID().toString();
    }
}
