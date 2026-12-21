from pydantic_core import ErrorDetails

from mex.backend.exceptions import BackendError
from mex.backend.graph.exceptions import GraphError


def test_graph_error() -> None:
    details = ErrorDetails(type="foo", loc=(9, 9), msg="danger", input=None)
    error = GraphError("Something is wrong", errors=(details,), retryable=True)
    assert error.args[0] == "Something is wrong"
    assert error.is_retryable()
    assert error.errors() == [details]


def test_backend_error_retryable() -> None:
    assert not BackendError("not retryable").is_retryable()
    assert BackendError("retryable", retryable=True).is_retryable()
