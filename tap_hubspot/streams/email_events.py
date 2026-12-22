from tap_hubspot.streams.abstracts import WindowedStream


class EmailEvents(WindowedStream):
    tap_stream_id = "email_events"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["startTimestamp"]
    data_key = "events"
    chunk_size_config = "email_chunk_size"
