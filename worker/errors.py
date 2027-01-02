class JobError(Exception):
    """A job could not be completed. `message` is shown to the user."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class TemporaryError(JobError):
    """Trying again later may work."""


class PermanentError(JobError):
    """Trying again will not help."""
