from typing import Annotated

from pydantic import BaseModel, Field

from mex.backend.types import (
    APIKey,
    ReferenceFieldName,
)
from mex.common.types import Identifier


class APIKeyDatabase(BaseModel):
    """A lookup from access level to list of allowed APIKeys.

    Access levels are hierarchical: `admin` keys may also write, `write` keys may also
    read. `admin` is only needed for destructive maintenance, like flushing the graph.
    """

    read: list[APIKey] = []
    write: list[APIKey] = []
    admin: list[APIKey] = []


class ReferenceFilter(BaseModel):
    """Reference filter definition with a field and list of identifiers."""

    field: ReferenceFieldName
    identifiers: Annotated[list[Identifier | None], Field(min_length=1, max_length=100)]
