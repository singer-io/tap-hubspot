from tap_hubspot.streams.abstracts import WindowedStream


class SubscriptionChanges(WindowedStream):
    tap_stream_id = "subscription_changes"
    key_properties = ["timestamp", "portalId", "recipient"]
    replication_method = "INCREMENTAL"
    replication_keys = ["startTimestamp"]
    data_key = "timeline"
    chunk_size_config = "subscription_chunk_size"
