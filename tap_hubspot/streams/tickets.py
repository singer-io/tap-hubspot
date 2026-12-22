from tap_hubspot.streams.abstracts import V3ObjectStream, get_selected_property_fields


class Tickets(V3ObjectStream):
    """
    `tickets` stream records.

    HubSpot's objects endpoint only returns active records unless archived=true is requested,
    so deleted tickets would otherwise be silently omitted instead of replicated with archived=true.
    """
    tap_stream_id = "tickets"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def get_params(self):
        base_params = {'limit': 100,
                       'associations': 'contact,company,deals',
                       'properties': get_selected_property_fields(self.catalog, self.metadata),
                       }
        return [
            {**base_params, 'archived': False},
            {**base_params, 'archived': True},
        ]
