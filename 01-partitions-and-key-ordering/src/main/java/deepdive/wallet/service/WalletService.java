package deepdive.wallet.service;

import deepdive.wallet.model.BetPlaced;
import deepdive.wallet.model.BetSettled;
import deepdive.wallet.model.Deposited;
import deepdive.wallet.model.Rejection;
import deepdive.wallet.model.WalletEvent;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The players' balances, kept in memory. Correct as long as each player's events arrive in the
 * order they happened: a bet needs the money to be there already, and a settlement needs its bet
 * to be placed already. Safe to call from several threads.
 */
public class WalletService {

    private final Map<String, Long> balances = new HashMap<>();
    private final Set<String> placedBets = new HashSet<>();
    private final List<Rejection> rejections = new ArrayList<>();
    private int applied;
    private final Object lock = new Object();

    public void apply(WalletEvent event) {
        synchronized (lock) {
            applyLocked(event);
        }
    }

    private void applyLocked(WalletEvent event) {
        applied++;
        switch (event) {
            case Deposited deposit -> credit(deposit.playerId(), deposit.amountCents());
            case BetPlaced bet -> {
                if (balanceOf(bet.playerId()) < bet.stakeCents()) {
                    reject(event, "insufficient funds: balance " + balanceOf(bet.playerId())
                            + " for a stake of " + bet.stakeCents());
                } else {
                    credit(bet.playerId(), -bet.stakeCents());
                    placedBets.add(bet.betId());
                }
            }
            case BetSettled settlement -> {
                if (!placedBets.contains(settlement.betId())) {
                    reject(event, "settles bet " + settlement.betId() + ", which was never placed");
                } else {
                    credit(settlement.playerId(), settlement.winCents());
                }
            }
        }
    }

    public long balanceOf(String playerId) {
        synchronized (lock) {
            return balances.getOrDefault(playerId, 0L);
        }
    }

    public List<Rejection> rejections() {
        synchronized (lock) {
            return List.copyOf(rejections);
        }
    }

    /** How many events have been applied, rejected ones included. */
    public int appliedCount() {
        synchronized (lock) {
            return applied;
        }
    }

    private void credit(String playerId, long cents) {
        balances.merge(playerId, cents, Long::sum);
    }

    private void reject(WalletEvent event, String reason) {
        rejections.add(new Rejection(event, reason));
    }
}
