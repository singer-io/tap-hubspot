class InvalidAuthException(Exception):
    pass

class SourceUnavailableException(Exception):
    pass

class DependencyException(Exception):
    pass

class UriTooLongException(Exception):
    pass

class HubspotForbiddenError(Exception):
    pass

class ValidationPredFailed(Exception):
    pass
