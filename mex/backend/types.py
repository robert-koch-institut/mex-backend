from enum import Enum, EnumMeta, _EnumDict
from itertools import chain

from pydantic import SecretStr

from mex.common.fields import (
    ALL_REFERENCE_FIELD_NAMES,
    FROZEN_FIELDS_BY_CLASS_NAME,
    REFERENCE_FIELDS_BY_CLASS_NAME,
    VOCABULARY_FIELDS_BY_CLASS_NAME,
)
from mex.common.models import (
    ADDITIVE_MODEL_CLASSES_BY_NAME,
    EXTRACTED_MODEL_CLASSES_BY_NAME,
    MERGED_MODEL_CLASSES_BY_NAME,
    RULE_MODEL_CLASSES_BY_NAME,
    SUBTRACTIVE_MODEL_CLASSES_BY_NAME,
)
from mex.common.transform import dromedary_to_snake, ensure_prefix

# fields from any extracted or additive class that contain vocabulary values
ALL_VOCABULARY_FIELD_NAMES = sorted(
    {
        field_name
        for class_name in chain(
            EXTRACTED_MODEL_CLASSES_BY_NAME,
            ADDITIVE_MODEL_CLASSES_BY_NAME,
        )
        for field_name in VOCABULARY_FIELDS_BY_CLASS_NAME[class_name]
    }
)

# reference fields that record where an item came from rather than what it is
# about. the frozen ones are only marked as such on the extracted variant, and
# `supersededBy` is not frozen at all, but is just as meaningless to predict
UNSUGGESTIBLE_REFERENCE_FIELD_NAMES = frozenset({"supersededBy"})


def _get_suggestible_fields(class_name: str, stem_type: str) -> list[str]:
    """Return the vocabulary and non-provenance reference fields of a class."""
    excluded = {
        *FROZEN_FIELDS_BY_CLASS_NAME[ensure_prefix(stem_type, "Extracted")],
        *UNSUGGESTIBLE_REFERENCE_FIELD_NAMES,
    }
    return [
        *VOCABULARY_FIELDS_BY_CLASS_NAME[class_name],
        *(
            field_name
            for field_name in REFERENCE_FIELDS_BY_CLASS_NAME[class_name]
            if field_name not in excluded
        ),
    ]


# fields the suggestion endpoint ranks, per extracted, additive or merged class
SUGGESTIBLE_FIELDS_BY_CLASS_NAME = {
    class_name: _get_suggestible_fields(class_name, model.stemType)
    for class_name, model in chain(
        EXTRACTED_MODEL_CLASSES_BY_NAME.items(),
        ADDITIVE_MODEL_CLASSES_BY_NAME.items(),
        MERGED_MODEL_CLASSES_BY_NAME.items(),
        SUBTRACTIVE_MODEL_CLASSES_BY_NAME.items(),
    )
}
ALL_SUGGESTIBLE_FIELD_NAMES = sorted(
    {
        field_name
        for field_names in SUGGESTIBLE_FIELDS_BY_CLASS_NAME.values()
        for field_name in field_names
    }
)


class AccessLevel(Enum):
    """Enum of access level."""

    READ = "read"
    WRITE = "write"
    ADMIN = "admin"


class CacheConnectorType(Enum):
    """Choice of available cache connectors."""

    MEMORY = "memory"
    VALKEY = "valkey"


class APIKey(SecretStr):
    """An API Key used for authenticating and authorizing a client."""

    def __repr__(self) -> str:
        """Return a secure representation of this key."""
        return f"APIKey('{self}')"


class DynamicStrEnum(EnumMeta):
    """Metaclass to dynamically populate an enumeration from a list of strings."""

    def __new__(
        cls: type[DynamicStrEnum], name: str, bases: tuple[type], dct: _EnumDict
    ) -> DynamicStrEnum:
        """Create a new enum by adding an entry for each name in the source."""
        for value in dct.pop("__names__"):
            dct[dromedary_to_snake(value).upper()] = value
        return super().__new__(cls, name, bases, dct)


class ExtractedType(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible types for extracted items."""

    __names__ = list(EXTRACTED_MODEL_CLASSES_BY_NAME)


class MergedType(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible types for merged items."""

    __names__ = list(MERGED_MODEL_CLASSES_BY_NAME)


class RuleType(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible types for rule items."""

    __names__ = list(RULE_MODEL_CLASSES_BY_NAME)


class ReferenceFieldName(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible field names that contain references."""

    __names__ = sorted(ALL_REFERENCE_FIELD_NAMES)


class VocabularyFieldName(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible field names that contain vocabulary values."""

    __names__ = ALL_VOCABULARY_FIELD_NAMES


class SuggestibleFieldName(Enum, metaclass=DynamicStrEnum):
    """Enumeration of possible field names the suggestion endpoint can rank."""

    __names__ = ALL_SUGGESTIBLE_FIELD_NAMES
