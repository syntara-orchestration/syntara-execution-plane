"""Disable HTTP redirect following on Kubernetes API clients.

The Execution Plane must never follow redirects from a cluster endpoint:
a public ``base_url`` that answers with a redirect to an
internal address would make EP pods send Kubernetes calls — including the
dispatch POST of the NetworkPolicy body — to an address AO's SSRF policy
rejects, over plain HTTP. Kubernetes API servers do not redirect.

The kubernetes Python client delegates to ``urllib3.PoolManager``, which
follows redirects by default. The client's ``Configuration`` maps its
``retries`` attribute into the pool manager's ``Retry`` object, so a
``Retry(redirect=0)`` disables redirect following at the pool level: a
redirect response surfaces as ``MaxRetryError`` ("too many redirects")
instead of being followed.

Centralize that setting here so every Configuration construction site in the
EP applies it identically, and document why the wire error looks the way it
does.
"""

from __future__ import annotations

import urllib3
from kubernetes import client

# total=5 matches urllib3's DEFAULT_TIMEOUT-ish retry budget the kubernetes
# client would otherwise install; redirect=0 removes redirects from that
# budget so any 30x fails the request instead of being followed.
NO_REDIRECT_RETRIES = urllib3.Retry(total=5, redirect=0)


def no_redirect_configuration() -> client.Configuration:
    """Build a Configuration whose connection pool never follows redirects.

    Every EP construction site for a Kubernetes client Configuration must go
    through this helper; constructing ``client.Configuration()`` directly
    reinstates urllib3's default redirect following.
    """
    configuration = client.Configuration()
    configuration.retries = NO_REDIRECT_RETRIES
    return configuration
