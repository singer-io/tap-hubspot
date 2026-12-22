from tap_hubspot.streams.abstracts import V3ObjectStream


class Owners(V3ObjectStream):
    """
    `owners` stream records.

    HubSpot's owners endpoint only returns active owners by default;
    deactivated/archived owners require a separate archived=true request.
    """
    tap_stream_id = "owners"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def get_params(self):
        return [
            {'limit': 500, 'archived': False},
            {'limit': 500, 'archived': True},
        ]
