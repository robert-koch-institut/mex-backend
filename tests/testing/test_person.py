from collections import deque
from typing import TYPE_CHECKING

import pytest
from starlette import status

from mex.backend.auxiliary.helpers import cached_primary_source
from mex.backend.graph.connector import GraphConnector
from mex.common.models import ExtractedPerson
from tests.conftest import MAX_M_OBJECT_GUID

if TYPE_CHECKING:  # pragma: no cover
    from fastapi.testclient import TestClient


@pytest.mark.integration
@pytest.mark.usefixtures("slapd_tls_unverified")
def test_get_current_person_success(
    testing_app_client_with_bearer_write_permission: TestClient,
) -> None:
    person = ExtractedPerson(
        hadPrimarySource=cached_primary_source("ldap").stableTargetId,
        identifierInPrimarySource=MAX_M_OBJECT_GUID,
        fullName=["Mueller, Max"],
    )
    deque(GraphConnector.get().ingest_items([person]))

    response = testing_app_client_with_bearer_write_permission.get(
        "/v0/merged-person/self"
    )

    assert response.status_code == status.HTTP_200_OK, response.text
    data = response.json()
    assert data["identifier"] == str(person.stableTargetId)
    assert data["fullName"] == ["Mueller, Max"]
