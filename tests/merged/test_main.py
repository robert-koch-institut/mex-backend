from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest
from starlette import status

from mex.backend.graph.exceptions import MergingError
from mex.backend.merged import main as merged_main
from mex.backend.merged.helpers import merge_items_in_graph
from mex.backend.rules.helpers import get_rule_set_from_graph, update_and_get_rule_set
from mex.common.merged.main import create_merged_item
from mex.common.models import (
    MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
    ExtractedOrganizationalUnit,
    OrganizationalUnitRuleSetRequest,
    SubtractiveOrganizationalUnit,
)
from mex.common.types import Identifier, Text, Validation

if TYPE_CHECKING:
    from fastapi.testclient import TestClient

    from tests.conftest import DummyData, DummyDataName, MockedGraph


def test_search_merged_items_mocked(
    client_with_api_key_read_permission: TestClient,
    mocked_graph: MockedGraph,
) -> None:
    unit = ExtractedOrganizationalUnit.model_validate(
        {
            "hadPrimarySource": "2222222222222222",
            "identifierInPrimarySource": "unit-1",
            "email": ["test@foo.bar"],
            "name": [
                {"value": "Eine unit von einer Org.", "language": "de"},
                {"value": "A unit of an org.", "language": "en"},
            ],
        }
    )
    mocked_graph.return_value = [
        {
            "items": [
                {
                    "_components": [
                        {
                            "identifier": unit.identifier,
                            "identifierInPrimarySource": unit.identifierInPrimarySource,
                            "stableTargetId": unit.stableTargetId,
                            "email": ["test@foo.bar"],
                            "entityType": "ExtractedOrganizationalUnit",
                            "_refs": [
                                {
                                    "label": "hadPrimarySource",
                                    "position": 0,
                                    "value": "2222222222222222",
                                },
                                {
                                    "label": "name",
                                    "position": 0,
                                    "value": {
                                        "value": "Eine unit von einer Org.",
                                        "language": "de",
                                    },
                                },
                                {
                                    "label": "name",
                                    "position": 1,
                                    "value": {
                                        "value": "A unit of an org.",
                                        "language": "en",
                                    },
                                },
                            ],
                        }
                    ],
                    "entityType": "MergedOrganizationalUnit",
                    "identifier": unit.stableTargetId,
                }
            ],
            "total": 14,
        }
    ]

    response = client_with_api_key_read_permission.get("/v0/merged-item")
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {
        "items": [
            {
                "$type": "MergedOrganizationalUnit",
                "alternativeName": [],
                "email": ["test@foo.bar"],
                "identifier": unit.stableTargetId,
                "name": [
                    {"language": "de", "value": "Eine unit von einer Org."},
                    {"language": "en", "value": "A unit of an org."},
                ],
                "parentUnit": None,
                "shortName": [],
                "supersededBy": None,
                "unitOf": [],
                "website": [],
            }
        ],
        "total": 14,
    }


@pytest.mark.parametrize(
    ("query_string", "expected"),
    [
        pytest.param(
            "?limit=1",
            {
                "items": [
                    {
                        "$type": "MergedPrimarySource",
                        "alternativeTitle": [],
                        "contact": [],
                        "contributor": [],
                        "description": [],
                        "documentation": [],
                        "identifier": "00000000000000",
                        "locatedAt": [],
                        "supersededBy": None,
                        "title": [{"value": "MEx", "language": None}],
                        "unitInCharge": [],
                        "version": None,
                    }
                ],
                "total": 12,
            },
            id="limit-1",
        ),
        pytest.param(
            "?limit=1&skip=9",
            {
                "items": [
                    {
                        "$type": "MergedOrganization",
                        "alternativeName": [],
                        "geprisId": [],
                        "gndId": [],
                        "identifier": "bFQoRhcVH5DHUv",
                        "isniId": [],
                        "officialName": [{"language": "de", "value": "RKI"}],
                        "rorId": [],
                        "country": [],
                        "shortName": [],
                        "supersededBy": None,
                        "viafId": [],
                        "wikidataId": [],
                    }
                ],
                "total": 12,
            },
            id="skip-9",
        ),
        pytest.param(
            "?entityType=MergedContactPoint",
            {
                "items": [
                    {
                        "$type": "MergedContactPoint",
                        "email": ["info@contact-point.one"],
                        "identifier": "bFQoRhcVH5DHUB",
                        "supersededBy": None,
                    },
                    {
                        "$type": "MergedContactPoint",
                        "email": ["help@contact-point.two"],
                        "identifier": "bFQoRhcVH5DHUD",
                        "supersededBy": None,
                    },
                ],
                "total": 2,
            },
            id="entity-type-contact-points",
        ),
        pytest.param(
            "?q=cool",
            {
                "items": [
                    {
                        "$type": "MergedPrimarySource",
                        "alternativeTitle": [],
                        "contact": [],
                        "contributor": [],
                        "description": [],
                        "documentation": [],
                        "identifier": "bFQoRhcVH5DHUt",
                        "locatedAt": [],
                        "supersededBy": None,
                        "title": [{"value": "Primary Source Two", "language": "en"}],
                        "unitInCharge": [],
                        "version": "Cool Version v2.13",
                    }
                ],
                "total": 1,
            },
            id="full-text-search",
        ),
        pytest.param(
            "?identifier=bFQoRhcVH5DHUx",
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUx",
                        "name": [{"language": "en", "value": "Unit 1"}],
                        "parentUnit": None,
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {"language": None, "title": None, "url": "https://ou-1"}
                        ],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-extracted-only",
        ),
        pytest.param(
            "?identifier=StandaloneRule",
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": ["1.7@rki.de"],
                        "identifier": "StandaloneRule",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": [],
                        "website": [],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-rule-set-only",
        ),
        pytest.param(
            "?identifier=bFQoRhcVH5DHUz",
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-extracted-and-ruleset",
        ),
        pytest.param(
            "?referencedIdentifier=bFQoRhcVH5DHUt&referenceField=hadPrimarySource",
            {
                "items": [
                    {
                        "$type": "MergedOrganization",
                        "alternativeName": [],
                        "geprisId": [],
                        "gndId": [],
                        "identifier": "bFQoRhcVH5DHUF",
                        "isniId": [],
                        "officialName": [
                            {"language": "de", "value": "RKI"},
                            {"language": "en", "value": "Robert Koch Institute"},
                        ],
                        "rorId": [],
                        "country": [],
                        "shortName": [],
                        "supersededBy": None,
                        "viafId": [],
                        "wikidataId": [],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUx",
                        "name": [{"language": "en", "value": "Unit 1"}],
                        "parentUnit": None,
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {"language": None, "title": None, "url": "https://ou-1"}
                        ],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    },
                ],
                "total": 3,
            },
            id="referenced-id-filter",
        ),
        pytest.param(
            f"?referencedIdentifier={MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID}&referenceField=hadPrimarySource",
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": ["1.7@rki.de"],
                        "identifier": "StandaloneRule",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": [],
                        "website": [],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    },
                ],
                "total": 2,
            },
            id="had-primary-source-mex-editor-filter",
        ),
        pytest.param(
            "?identifier=thisIdDoesNotExist",
            {"items": [], "total": 0},
            id="identifier-not-found",
        ),
        pytest.param(
            "?q=queryNotFound",
            {"items": [], "total": 0},
            id="full-text-not-found",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_search_merged_items(
    client_with_api_key_read_permission: TestClient,
    query_string: str,
    expected: dict[str, Any],
) -> None:
    response = client_with_api_key_read_permission.get(f"/v0/merged-item{query_string}")
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(
            {"limit": 1},
            {
                "items": [
                    {
                        "$type": "MergedPrimarySource",
                        "alternativeTitle": [],
                        "contact": [],
                        "contributor": [],
                        "description": [],
                        "documentation": [],
                        "identifier": "00000000000000",
                        "locatedAt": [],
                        "supersededBy": None,
                        "title": [{"value": "MEx", "language": None}],
                        "unitInCharge": [],
                        "version": None,
                    }
                ],
                "total": 12,
            },
            id="limit-1",
        ),
        pytest.param(
            {"limit": 1, "skip": 9},
            {
                "items": [
                    {
                        "$type": "MergedOrganization",
                        "alternativeName": [],
                        "geprisId": [],
                        "gndId": [],
                        "identifier": "bFQoRhcVH5DHUv",
                        "isniId": [],
                        "officialName": [{"language": "de", "value": "RKI"}],
                        "rorId": [],
                        "country": [],
                        "shortName": [],
                        "supersededBy": None,
                        "viafId": [],
                        "wikidataId": [],
                    }
                ],
                "total": 12,
            },
            id="skip-9",
        ),
        pytest.param(
            {"entityType": ["MergedContactPoint"]},
            {
                "items": [
                    {
                        "$type": "MergedContactPoint",
                        "email": ["info@contact-point.one"],
                        "identifier": "bFQoRhcVH5DHUB",
                        "supersededBy": None,
                    },
                    {
                        "$type": "MergedContactPoint",
                        "email": ["help@contact-point.two"],
                        "identifier": "bFQoRhcVH5DHUD",
                        "supersededBy": None,
                    },
                ],
                "total": 2,
            },
            id="entity-type-contact-points",
        ),
        pytest.param(
            {"q": "cool"},
            {
                "items": [
                    {
                        "$type": "MergedPrimarySource",
                        "alternativeTitle": [],
                        "contact": [],
                        "contributor": [],
                        "description": [],
                        "documentation": [],
                        "identifier": "bFQoRhcVH5DHUt",
                        "locatedAt": [],
                        "supersededBy": None,
                        "title": [{"value": "Primary Source Two", "language": "en"}],
                        "unitInCharge": [],
                        "version": "Cool Version v2.13",
                    }
                ],
                "total": 1,
            },
            id="full-text-search",
        ),
        pytest.param(
            {"identifier": "bFQoRhcVH5DHUx"},
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUx",
                        "name": [{"language": "en", "value": "Unit 1"}],
                        "parentUnit": None,
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {"language": None, "title": None, "url": "https://ou-1"}
                        ],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-extracted-only",
        ),
        pytest.param(
            {"identifier": "StandaloneRule"},
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": ["1.7@rki.de"],
                        "identifier": "StandaloneRule",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": [],
                        "website": [],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-rule-set-only",
        ),
        pytest.param(
            {"identifier": "bFQoRhcVH5DHUz"},
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    }
                ],
                "total": 1,
            },
            id="identifier-filter-extracted-and-ruleset",
        ),
        pytest.param(
            {
                "referenceFilters": [
                    {"field": "hadPrimarySource", "identifiers": ["bFQoRhcVH5DHUt"]}
                ]
            },
            {
                "items": [
                    {
                        "$type": "MergedOrganization",
                        "alternativeName": [],
                        "geprisId": [],
                        "gndId": [],
                        "identifier": "bFQoRhcVH5DHUF",
                        "isniId": [],
                        "officialName": [
                            {"language": "de", "value": "RKI"},
                            {"language": "en", "value": "Robert Koch Institute"},
                        ],
                        "rorId": [],
                        "country": [],
                        "shortName": [],
                        "supersededBy": None,
                        "viafId": [],
                        "wikidataId": [],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUx",
                        "name": [{"language": "en", "value": "Unit 1"}],
                        "parentUnit": None,
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {"language": None, "title": None, "url": "https://ou-1"}
                        ],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    },
                ],
                "total": 3,
            },
            id="referenced-id-filter",
        ),
        pytest.param(
            {
                "referenceFilters": [
                    {"field": "hadPrimarySource", "identifiers": ["00000000000002"]}
                ]
            },
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": ["1.7@rki.de"],
                        "identifier": "StandaloneRule",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": [],
                        "website": [],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    },
                ],
                "total": 2,
            },
            id="had-primary-source-mex-editor-filter",
        ),
        pytest.param(
            {"identifier": "thisIdDoesNotExist"},
            {"items": [], "total": 0},
            id="identifier-not-found",
        ),
        pytest.param(
            {"q": "queryNotFound"},
            {"items": [], "total": 0},
            id="full-text-not-found",
        ),
        pytest.param(
            {
                "referenceFilters": [
                    {
                        "field": "hadPrimarySource",
                        "identifiers": ["bFQoRhcVH5DHUt"],
                    },
                    {
                        "field": "unitOf",
                        "identifiers": ["bFQoRhcVH5DHUv"],
                    },
                ]
            },
            {
                "items": [
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUx",
                        "name": [{"language": "en", "value": "Unit 1"}],
                        "parentUnit": None,
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {"language": None, "title": None, "url": "https://ou-1"}
                        ],
                    },
                    {
                        "$type": "MergedOrganizationalUnit",
                        "alternativeName": [],
                        "email": [],
                        "identifier": "bFQoRhcVH5DHUz",
                        "name": [{"language": "de", "value": "Abteilung 1.6"}],
                        "parentUnit": "bFQoRhcVH5DHUx",
                        "shortName": [],
                        "supersededBy": None,
                        "unitOf": ["bFQoRhcVH5DHUv"],
                        "website": [
                            {
                                "language": None,
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                            }
                        ],
                    },
                ],
                "total": 2,
            },
            id="multiple-reference-filters-and",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_search_merged_items_advanced(
    client_with_api_key_read_permission: TestClient,
    payload: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    response = client_with_api_key_read_permission.post(
        "/v0/merged-item/_search", json=payload
    )
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == expected


@pytest.mark.integration
def test_search_merged_items_reference_filter_combination_across_components(
    client_with_api_key_read_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    # when multiple reference filters are combined (AND), the references may live on
    # different components of the same merged item: `unit_2` carries its
    # `hadPrimarySource` on the extracted component, while `parentUnit` was added by
    # an editor via an additive rule. each filter matches the merged item on its own,
    # so their AND-combination must match it too.
    unit_1 = loaded_dummy_data["unit_1"]
    unit_2 = loaded_dummy_data["unit_2"]
    primary_source_2 = loaded_dummy_data["primary_source_2"]

    parent_unit_filter = {
        "field": "parentUnit",
        "identifiers": [str(unit_1.stableTargetId)],  # only on unit_2's additive rule
    }
    primary_source_filter = {
        "field": "hadPrimarySource",
        # only on unit_2's extracted component
        "identifiers": [str(primary_source_2.stableTargetId)],
    }

    # sanity check: each filter matches the merged unit on its own
    for reference_filter in (parent_unit_filter, primary_source_filter):
        response = client_with_api_key_read_permission.post(
            "/v0/merged-item/_search",
            json={"referenceFilters": [reference_filter]},
        )
        assert response.status_code == status.HTTP_200_OK, response.text
        identifiers = [item["identifier"] for item in response.json()["items"]]
        assert str(unit_2.stableTargetId) in identifiers, reference_filter

    # combining the rule-added `parentUnit` filter with the extracted
    # `hadPrimarySource` filter must still match the merged unit -- and only it
    response = client_with_api_key_read_permission.post(
        "/v0/merged-item/_search",
        json={"referenceFilters": [parent_unit_filter, primary_source_filter]},
    )
    assert response.status_code == status.HTTP_200_OK, response.text
    body = response.json()
    assert body["total"] == 1
    assert [item["identifier"] for item in body["items"]] == [
        str(unit_2.stableTargetId)
    ]


@pytest.mark.integration
def test_search_merged_items_skip_on_validation_error(
    client_with_api_key_read_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    response = client_with_api_key_read_permission.get(
        "/v0/merged-item?entityType=MergedOrganizationalUnit"
    )
    assert response.status_code == status.HTTP_200_OK, response.text
    assert len(response.json()["items"]) == 3

    # remove the name from org unit 2 to make it invalid
    unit_2 = loaded_dummy_data["unit_2"]
    update_and_get_rule_set(
        stable_target_id=unit_2.stableTargetId,
        rule_set=OrganizationalUnitRuleSetRequest(
            subtractive=SubtractiveOrganizationalUnit(name=unit_2.name)
        ),
    )
    response = client_with_api_key_read_permission.get(
        "/v0/merged-item?entityType=MergedOrganizationalUnit"
    )
    assert response.status_code == status.HTTP_200_OK, response.text
    # expect org unit 2 to be filtered out (only unit 1 and 3 remain)
    assert response.json() == {
        "items": [
            {
                "$type": "MergedOrganizationalUnit",
                "alternativeName": [],
                "email": ["1.7@rki.de"],
                "identifier": "StandaloneRule",
                "name": [{"language": "de", "value": "Abteilung 1.7"}],
                "parentUnit": "bFQoRhcVH5DHUx",
                "shortName": [],
                "supersededBy": None,
                "unitOf": [],
                "website": [],
            },
            {
                "$type": "MergedOrganizationalUnit",
                "alternativeName": [],
                "email": [],
                "identifier": "bFQoRhcVH5DHUx",
                "name": [{"language": "en", "value": "Unit 1"}],
                "parentUnit": None,
                "shortName": [],
                "supersededBy": None,
                "unitOf": ["bFQoRhcVH5DHUv"],
                "website": [{"language": None, "title": None, "url": "https://ou-1"}],
            },
        ],
        "total": 3,  # the total still contains the filtered-out items :/
    }


@pytest.mark.integration
def test_search_merged_items_invalid_reference_field_filter(
    client_with_api_key_read_permission: TestClient,
) -> None:
    response = client_with_api_key_read_permission.post(
        "/v0/merged-item/_search",
        json={"referenceFilters": [{"field": "description", "identifiers": ["x"]}]},
    )
    assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT, response.text
    assert (
        "Input should be 'accessPlatform', 'accessService', 'affiliation'"  # ...
        in response.text
    )


@pytest.mark.integration
def test_search_merged_items_in_graph_bad_request(
    client_with_api_key_read_permission: TestClient,
) -> None:
    response = client_with_api_key_read_permission.get(
        "/v0/merged-item?referenceField=hadPrimarySource"
    )
    assert response.status_code == status.HTTP_400_BAD_REQUEST, response.text
    assert (
        "Must provide referencedIdentifier AND referenceField or neither."
        in response.text
    )


@pytest.mark.integration
def test_get_merged_item(
    client_with_api_key_read_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    extracted_organization_1 = loaded_dummy_data["organization_1"]

    merged_organization = create_merged_item(
        identifier=extracted_organization_1.stableTargetId,
        extracted_items=[extracted_organization_1],
        rule_set=None,
        validation=Validation.STRICT,
    )
    response = client_with_api_key_read_permission.get(
        f"/v0/merged-item/{merged_organization.identifier}"
    )
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == merged_organization.model_dump(by_alias=True, mode="json")


@pytest.mark.integration
def test_get_merged_item_not_found(
    client_with_api_key_read_permission: TestClient,
) -> None:
    response = client_with_api_key_read_permission.get(
        "/v0/merged-item/notARealIdentifier"
    )
    assert response.status_code == status.HTTP_404_NOT_FOUND, response.text


@pytest.mark.parametrize(
    ("item_name", "url_params"),
    [
        pytest.param(
            "activity_1",
            "",
            id="no-rule-set-no-param",
        ),
        pytest.param(
            "activity_1",
            "includeRuleSet=true",
            id="no-rule-set-with-param",
        ),
        pytest.param(
            "unit_2",
            "includeRuleSet=true",
            id="with-rule-set-needs-param",
        ),
        pytest.param(
            "unit_3_standalone_rule_set",
            "includeRuleSet=true",
            id="rule-set-only-needs-param",
        ),
    ],
)
@pytest.mark.integration
def test_delete_merged_item(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
    item_name: DummyDataName,
    url_params: str,
) -> None:
    # Get item for current test
    item = loaded_dummy_data[item_name]

    # Attempt to delete the item
    response = client_with_api_key_write_permission.delete(
        f"/v0/merged-item/{item.stableTargetId}?{url_params}"
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text
    assert response.content == b""

    # Verify item is deleted
    get_response = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{item.stableTargetId}"
    )
    assert get_response.status_code == status.HTTP_404_NOT_FOUND, response.text


@pytest.mark.parametrize(
    (
        "item_name",
        "url_params",
        "status_code_delete",
        "status_code_after",
    ),
    [
        pytest.param(
            "unit_2",
            "",
            status.HTTP_412_PRECONDITION_FAILED,
            status.HTTP_200_OK,
            id="rule-set-without-param",
        ),
        pytest.param(
            "unit_2",
            "includeRuleSet=false",
            status.HTTP_412_PRECONDITION_FAILED,
            status.HTTP_200_OK,
            id="rule-set-explicit-false",
        ),
        pytest.param(
            "contact_point_1",
            "",
            status.HTTP_409_CONFLICT,
            status.HTTP_200_OK,
            id="inbound-connections",
        ),
        pytest.param(
            "not_a_real_item",
            "",
            status.HTTP_404_NOT_FOUND,
            status.HTTP_404_NOT_FOUND,
            id="not-found",
        ),
    ],
)
@pytest.mark.integration
def test_delete_merged_item_fails(  # noqa: PLR0913, PLR0917
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
    item_name: DummyDataName,
    url_params: str,
    status_code_delete: int,
    status_code_after: int,
) -> None:
    # Get item for current test
    try:
        item = loaded_dummy_data[item_name]
    except KeyError:
        item = Mock(stableTargetId="notARealIdentifier")

    # Should fail when there are rules, but `includeRuleSet` is not set to `true`
    response = client_with_api_key_write_permission.delete(
        f"/v0/merged-item/{item.stableTargetId}?{url_params}"
    )
    assert response.status_code == status_code_delete, response.text

    # Item should still exist (deletion failed)
    get_response = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{item.stableTargetId}"
    )
    assert get_response.status_code == status_code_after, response.text


@pytest.mark.integration
def test_delete_merged_item_forbidden_for_read_only(
    client_with_api_key_read_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    item = loaded_dummy_data["activity_1"]
    response = client_with_api_key_read_permission.delete(
        f"/v0/merged-item/{item.stableTargetId}?includeRuleSet=true"
    )
    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text


@pytest.mark.integration
def test_merge_items(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    # `stableTargetId` is computed by the identity provider on every access, so the
    # goner's id has to be captured before the merge re-points it at the keeper
    goner_identifier = loaded_dummy_data["organization_1"].stableTargetId
    keeper_identifier = loaded_dummy_data["organization_2"].stableTargetId
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": goner_identifier,
            "keeperIdentifier": keeper_identifier,
        },
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # the keeper absorbed the goner's extracted item
    keeper = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{keeper_identifier}"
    )
    assert keeper.status_code == status.HTTP_200_OK, keeper.text
    assert sorted(text["value"] for text in keeper.json()["officialName"]) == [
        "RKI",
        "Robert Koch Institute",
    ]

    # the goner became a tombstone, so its rule set is nothing but supersededBy
    rule_set = client_with_api_key_write_permission.get(
        f"/v0/rule-set/{goner_identifier}"
    )
    assert rule_set.status_code == status.HTTP_200_OK, rule_set.text
    assert rule_set.json()["additive"]["supersededBy"] == str(keeper_identifier)
    assert rule_set.json()["additive"]["officialName"] == []


@pytest.mark.integration
def test_merge_items_leaves_valid_tombstone(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    goner_identifier = loaded_dummy_data["organization_1"].stableTargetId
    keeper_identifier = loaded_dummy_data["organization_2"].stableTargetId
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": goner_identifier,
            "keeperIdentifier": keeper_identifier,
        },
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # the merged-away item validates as a tombstone that only points at the keeper
    fetched = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{goner_identifier}"
    )
    assert fetched.status_code == status.HTTP_200_OK, fetched.text
    assert {
        key: value for key, value in fetched.json().items() if value not in ([], None)
    } == {
        "$type": "MergedOrganization",
        "identifier": str(goner_identifier),
        "supersededBy": str(keeper_identifier),
    }

    searched = client_with_api_key_write_permission.get(
        "/v0/merged-item", params={"entityType": ["MergedOrganization"]}
    )
    assert searched.status_code == status.HTTP_200_OK, searched.text
    # search returns the tombstone as well, consumers tell it apart by `supersededBy`
    assert {
        item["identifier"]: item["supersededBy"] for item in searched.json()["items"]
    } == {
        str(keeper_identifier): None,
        str(goner_identifier): str(keeper_identifier),
    }


@pytest.mark.integration
def test_merge_items_previews_tombstone(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    goner_identifier = loaded_dummy_data["organization_1"].stableTargetId
    keeper_identifier = loaded_dummy_data["organization_2"].stableTargetId
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": goner_identifier,
            "keeperIdentifier": keeper_identifier,
        },
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # the preview of the tombstone only points at the keeper
    fetched = client_with_api_key_write_permission.get(
        f"/v0/preview-item/{goner_identifier}"
    )
    assert fetched.status_code == status.HTTP_200_OK, fetched.text
    assert {
        key: value for key, value in fetched.json().items() if value not in ([], None)
    } == {
        "$type": "PreviewOrganization",
        "identifier": str(goner_identifier),
        "supersededBy": str(keeper_identifier),
    }

    # preview search returns the tombstone as well, editors tell it apart by
    # `supersededBy`
    expected = {
        str(keeper_identifier): None,
        str(goner_identifier): str(keeper_identifier),
    }
    searched = client_with_api_key_write_permission.get(
        "/v0/preview-item", params={"entityType": ["MergedOrganization"]}
    )
    assert searched.status_code == status.HTTP_200_OK, searched.text
    assert {
        item["identifier"]: item["supersededBy"] for item in searched.json()["items"]
    } == expected

    searched_advanced = client_with_api_key_write_permission.post(
        "/v0/preview-item/_search", json={"entityType": ["MergedOrganization"]}
    )
    assert searched_advanced.status_code == status.HTTP_200_OK, searched_advanced.text
    assert {
        item["identifier"]: item["supersededBy"]
        for item in searched_advanced.json()["items"]
    } == expected


@pytest.mark.integration
def test_merge_items_exports_tombstone(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    goner_identifier = loaded_dummy_data["organization_1"].stableTargetId
    keeper_identifier = loaded_dummy_data["organization_2"].stableTargetId
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": goner_identifier,
            "keeperIdentifier": keeper_identifier,
        },
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # tombstones are exported rather than dropped, so that consumers holding the
    # goner's identifier can follow `supersededBy` to the keeper
    exported = client_with_api_key_write_permission.get(
        "/v0/publishable-merged-item",
        params={"entityType": ["MergedOrganization"], "publishingTarget": "invenio"},
    )
    assert exported.status_code == status.HTTP_200_OK, exported.text
    assert exported.json()["total"] == 2
    assert {
        item["identifier"]: item["supersededBy"] for item in exported.json()["items"]
    } == {
        str(keeper_identifier): None,
        str(goner_identifier): str(keeper_identifier),
    }


@pytest.mark.integration
def test_merge_items_relinks_earlier_tombstones(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    first_goner = Identifier("StandaloneRule")
    second_goner = loaded_dummy_data["unit_2"].stableTargetId
    keeper = loaded_dummy_data["unit_1"].stableTargetId
    for goner_identifier, keeper_identifier in (
        (first_goner, second_goner),
        (second_goner, keeper),
    ):
        response = client_with_api_key_write_permission.post(
            "/v0/merge/",
            json={
                "gonerIdentifier": goner_identifier,
                "keeperIdentifier": keeper_identifier,
            },
        )
        assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # the earlier tombstone is re-linked as well, so consumers never have to hop
    # across a chain of tombstones to reach the item that is still alive
    for tombstone in (first_goner, second_goner):
        fetched = client_with_api_key_write_permission.get(
            f"/v0/merged-item/{tombstone}"
        )
        assert fetched.status_code == status.HTTP_200_OK, fetched.text
        assert fetched.json()["supersededBy"] == str(keeper)


@pytest.mark.integration
def test_merge_items_then_rerun_extractor(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    goner_extracted = loaded_dummy_data["organization_1"]
    goner_identifier = goner_extracted.stableTargetId
    keeper_identifier = loaded_dummy_data["organization_2"].stableTargetId
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": goner_identifier,
            "keeperIdentifier": keeper_identifier,
        },
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # an extractor delivers the goner's item again, with an updated value
    rerun = goner_extracted.model_copy(
        update={
            "officialName": [Text(value="Robert Koch-Institut", language=None)],
        }
    )
    response = client_with_api_key_write_permission.post(
        "/v0/ingest", json={"items": [rerun]}
    )
    assert response.status_code == status.HTTP_204_NO_CONTENT, response.text

    # the re-ingested item lands on the keeper instead of resurrecting the goner
    keeper = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{keeper_identifier}"
    )
    assert keeper.status_code == status.HTTP_200_OK, keeper.text
    assert sorted(text["value"] for text in keeper.json()["officialName"]) == [
        "RKI",
        "Robert Koch Institute",
        "Robert Koch-Institut",
    ]
    goner = client_with_api_key_write_permission.get(
        f"/v0/merged-item/{goner_identifier}"
    )
    assert goner.status_code == status.HTTP_200_OK, goner.text
    assert goner.json()["supersededBy"] == str(keeper_identifier)
    assert goner.json()["officialName"] == []


@pytest.mark.integration
def test_merge_items_precondition_error(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": loaded_dummy_data["organization_1"].stableTargetId,
            "keeperIdentifier": loaded_dummy_data["unit_1"].stableTargetId,
        },
    )
    assert response.status_code == status.HTTP_400_BAD_REQUEST, response.text
    assert "same_merged_type" in response.text


@pytest.mark.integration
def test_delete_merged_item_of_superseded_item(
    client_with_api_key_write_permission: TestClient,
    loaded_dummy_data: DummyData,
) -> None:
    goner_id = loaded_dummy_data["organization_1"].stableTargetId
    keeper_id = loaded_dummy_data["organization_2"].stableTargetId
    merge_items_in_graph(goner_id, keeper_id)

    response = client_with_api_key_write_permission.delete(
        f"/v0/merged-item/{goner_id}?includeRuleSet=true"
    )

    assert response.status_code == status.HTTP_400_BAD_REQUEST, response.text
    assert f"was merged into {keeper_id}" in response.text
    tombstone = get_rule_set_from_graph(goner_id)
    assert tombstone
    assert tombstone.additive.supersededBy == keeper_id


@pytest.mark.parametrize(
    ("retryable", "expected_status"),
    [
        pytest.param(True, status.HTTP_429_TOO_MANY_REQUESTS, id="retryable"),
        pytest.param(False, status.HTTP_400_BAD_REQUEST, id="not retryable"),
    ],
)
def test_merge_items_maps_merging_errors(
    client_with_api_key_write_permission: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    retryable: bool,  # noqa: FBT001
    expected_status: int,
) -> None:
    monkeypatch.setattr(
        merged_main,
        "merge_items_in_graph",
        Mock(side_effect=MergingError("merge failed", retryable=retryable)),
    )
    response = client_with_api_key_write_permission.post(
        "/v0/merge/",
        json={
            "gonerIdentifier": str(Identifier.generate(1)),
            "keeperIdentifier": str(Identifier.generate(2)),
        },
    )
    assert response.status_code == expected_status, response.text
    assert response.json() == {"detail": ["merge failed"]}
