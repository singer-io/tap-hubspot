#!/usr/bin/env python3
from singer import utils

from tap_hubspot.client import LOGGER, Client, default_config
from tap_hubspot.discover import do_discover
from tap_hubspot.sync import do_sync

def main_impl():
    args = utils.parse_args(["start_date"])

    config = {**default_config(), **args.config}

    if config['api_key'] is None and (
        config['redirect_uri'] is None
        or config['client_id'] is None
        or config['client_secret'] is None
        or config['refresh_token'] is None
    ):
        raise ValueError(
            'Config must contain "api_key" or all of '
            '("redirect_uri", "client_id", "client_secret", "refresh_token")'
        )

    state = {}

    if str(config.get('select_fields_by_default')).lower() not in ['none', 'true', 'false']:
        raise ValueError(
            "Invalid value for select_fields_by_default. It should be either 'true' or 'false'.")

    config['select_fields_by_default'] = (
        str(config.get('select_fields_by_default', 'true')).lower() != 'false')

    if args.state:
        state.update(args.state)

    client = Client(config)

    if args.discover:
        do_discover(client)
    elif args.catalog:
        do_sync(state, args.catalog.to_dict(), client)
    elif args.properties:
        do_sync(state, args.properties, client)
    else:
        LOGGER.info("No properties were selected")

def main():
    try:
        main_impl()
    except Exception as exc:
        LOGGER.critical(exc)
        raise exc

if __name__ == '__main__':
    main()
