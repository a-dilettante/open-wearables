"""Safe terminal categories for owner-only Garmin original projection."""


class UnsupportedPersonalOriginalError(ValueError):
    """A valid saved original has no exact owned workout publication target."""
