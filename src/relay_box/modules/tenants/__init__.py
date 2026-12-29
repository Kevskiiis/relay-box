"""Public surface of the tenants module."""

from relay_box.modules.tenants.schemas import SCOPES, IssuedCredential, Principal
from relay_box.modules.tenants.service import TenantAuthenticator, TenantOperator

__all__ = [
    "SCOPES",
    "IssuedCredential",
    "Principal",
    "TenantAuthenticator",
    "TenantOperator",
]
