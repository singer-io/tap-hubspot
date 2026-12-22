from tap_hubspot.streams.abstracts import V3ObjectStream, get_selected_property_fields

default_contact_params = {
    'showListMemberships': True,
    'includeVersion': True,
    'count': 100,
}

class Contacts(V3ObjectStream):
    tap_stream_id = "contacts"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def get_params(self):
        return {
            'limit': 100,
            'properties': get_selected_property_fields(self.catalog, self.metadata),
            'associations': 'tickets,companies,deals'
        }
