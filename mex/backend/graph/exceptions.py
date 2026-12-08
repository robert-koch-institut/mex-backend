from typing import TYPE_CHECKING, Any

from mex.backend.exceptions import BackendError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pydantic_core import ErrorDetails


class NoResultFoundError(BackendError):
    """A database result was required but none was found."""


class MultipleResultsFoundError(BackendError):
    """A single database result was required but more than one were found."""


class InconsistentGraphError(BackendError):
    """Exception raised for inconsistencies found in the graph database."""


class IncompatibleVersionError(BackendError):
    """Exception raised when the version of a connected service is too old."""


class GraphError(BackendError):
    """Graph error that can be constructed with more error metadata."""

    def __init__(
        self,
        *args: Any,  # noqa: ANN401
        errors: Sequence[ErrorDetails] = (),
        retryable: bool = False,
    ) -> None:
        """Construct a new ingestion failure with underlying details."""
        super().__init__(*args)
        self._errors = list(errors)
        self._retryable = retryable

    def errors(self) -> list[ErrorDetails]:
        """Details about underlying errors."""
        return self._errors

    def is_retryable(self) -> bool:
        """Whether the error is retryable."""
        return self._retryable


class IngestionError(GraphError):
    """Error for ingestion failures with underlying details."""


class MergingError(GraphError):
    """Exception raised for errors during the merging process."""


class DeletionFailedError(GraphError):
    """Exception raised when the the specified item could not be deleted."""


class SupersededItemError(BackendError):
    """Merged items that were merged away may not be edited or referenced.

    Also raised when `supersededBy` is set by anything but the merging operation.
    """
