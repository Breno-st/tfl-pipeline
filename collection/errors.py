"""Exception types used by the collection layer.

Each type maps to one decision in the reprocessing flow:

* ``TransientError``      -- retried inside the request (timeouts, HTTP 429 and 5xx).
* ``MissingDataError``    -- the API has no data for the key (HTTP 400/404, empty result).
* ``CorruptPayloadError`` -- the response arrived but failed validation or parsing.
* ``PermanentError``      -- the request cannot succeed as sent; the key is marked failed.
* ``AccessError``         -- credentials rejected; the whole run stops.
"""

from __future__ import annotations


class CollectionError(Exception):
    """Base class for every error raised by the collection layer."""


class TransientError(CollectionError):
    """A failure that may succeed on retry."""


class MissingDataError(CollectionError):
    """The API has no data for this key."""


class PermanentError(CollectionError):
    """A failure that retrying will not fix."""


class AccessError(CollectionError):
    """Credentials were rejected. Not retried and not recorded per key."""


class CorruptPayloadError(CollectionError):
    """The payload failed parsing or validation.

    ``payload`` keeps what was received (a dict, or the raw text when it was not JSON)
    so it can be quarantined for inspection.
    """

    def __init__(self, message: str, payload: object = None) -> None:
        super().__init__(message)
        self.payload = payload
