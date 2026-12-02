package deepdive.wallet.model;

/** An event the wallet refused to apply, and why. */
public record Rejection(WalletEvent event, String reason) {
}
