package deepdive.wallet.model;

/** The round the bet was on has ended: the win (0 for a lost bet) is credited to the player. */
public record BetSettled(String eventId, String playerId, String betId, long winCents) implements WalletEvent {
}
