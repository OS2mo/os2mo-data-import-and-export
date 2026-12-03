from typing import Awaitable
from typing import Callable
from uuid import UUID

import pytest
from fastramqpi.ra_utils.load_settings import load_settings

from integrations.opus.mora_helper_shim import MoraHelperShim


@pytest.fixture(scope="module")
def helper() -> MoraHelperShim:
    settings = load_settings()
    return MoraHelperShim(hostname=settings["mora.base"], use_cache=False)


@pytest.mark.integration_test_no_fastramqpi
async def test_lookup_address(
    helper: MoraHelperShim,
    create_address_type: Callable[[str], Awaitable[UUID]],
    create_address: Callable[[UUID, str], Awaitable[UUID]],
) -> None:
    email_type = await create_address_type("email")
    email = await create_address(email_type, "gneurshk@example.com")
    dar_type = await create_address_type("dar")
    dar = await create_address(dar_type, "Gneurshkgade 42, 1. th, 0555 Gneurshkby")

    helper._mo_lookup(str(email), "e/{}/details/address")
