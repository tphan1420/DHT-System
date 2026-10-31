package kadshare.dht;

import java.util.List;
import java.util.concurrent.TimeoutException;

/** A lookup exhausted its budget; partial results come from successfully processed replies. */
public final class LookupTimeoutException extends TimeoutException {
    private static final long serialVersionUID = 1L;
    private final List<Contact> partialContacts;
    private final List<ProviderEntry> partialProviders;

    public LookupTimeoutException(List<Contact> partialContacts) {
        this(partialContacts, List.of());
    }

    public LookupTimeoutException(List<Contact> partialContacts, List<ProviderEntry> partialProviders) {
        super("DHT lookup exceeded its time budget");
        this.partialContacts = List.copyOf(partialContacts);
        this.partialProviders = List.copyOf(partialProviders);
    }

    public List<Contact> partialContacts() {
        return partialContacts;
    }

    public List<ProviderEntry> partialProviders() {
        return partialProviders;
    }
}
