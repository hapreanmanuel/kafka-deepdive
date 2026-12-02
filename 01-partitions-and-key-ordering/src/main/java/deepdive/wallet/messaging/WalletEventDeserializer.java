package deepdive.wallet.messaging;

import deepdive.wallet.model.WalletEvent;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.databind.json.JsonMapper;

/** Reads a wallet event from the JSON bytes of a record's value. */
public class WalletEventDeserializer implements Deserializer<WalletEvent> {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public WalletEvent deserialize(String topic, byte[] data) {
        return data == null ? null : JSON.readValue(data, WalletEvent.class);
    }
}
