from mex.backend.exceptions import BackendError


class SupersededByError(BackendError):
    """Rule-set endpoints may not set or remove `supersededBy`; only merging may."""
