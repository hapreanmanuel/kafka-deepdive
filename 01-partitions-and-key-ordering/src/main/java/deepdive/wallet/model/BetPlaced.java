package deepdive.wallet.model;

/** The player bet the stake on a game round: their balance goes down, if it covers the stake. */
public record BetPlaced(String eventId, String playerId, String betId, long stakeCents) implements WalletEvent {
}
