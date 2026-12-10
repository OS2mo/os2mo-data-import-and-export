from typing import AsyncIterator
from uuid import UUID

import pytest
from fastramqpi.ra_utils.load_settings import load_settings
from fastramqpi.raclients.graph.client import GraphQLClient
from gql import gql
from gql.client import AsyncClientSession
from more_itertools import one
from pydantic import AnyHttpUrl
from pydantic import parse_obj_as

from integrations.opus.mora_helper_shim import MoraHelperShim


async def _create_facet(gql_client: AsyncClientSession, user_key: str) -> UUID:
    mutation = gql("""
        mutation CreateFacet($user_key: String!) {
            facet_create(
                input: {
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    published: "Publiceret"
                    user_key: $user_key
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(mutation, variable_values={"user_key": user_key})
    return UUID(res["facet_create"]["uuid"])


async def _create_class(
    gql_client: AsyncClientSession, facet: UUID, user_key: str
) -> UUID:
    mutation = gql("""
        mutation CreateClass($facet_uuid: UUID!, $user_key: String!) {
            class_create(
                input: {
                    scope: "TEXT"
                    name: $user_key
                    user_key: $user_key
                    facet_uuid: $facet_uuid
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    published: "Publiceret"
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        mutation, variable_values={"facet_uuid": str(facet), "user_key": user_key}
    )
    return UUID(res["class_create"]["uuid"])


@pytest.fixture(scope="module")
def helper() -> MoraHelperShim:
    settings = load_settings()
    return MoraHelperShim(hostname=settings["mora.base"], use_cache=False)


@pytest.fixture(scope="module")
async def gql_client() -> AsyncIterator[AsyncClientSession]:
    """Authenticated GraphQL codegen client for OS2mo."""

    settings = load_settings()
    url = f"{settings['mora.base']}/graphql/v30"

    client = GraphQLClient(
        url=url,
        client_id=settings["client_id"],
        client_secret=settings["client_secret"],
        auth_realm=settings["auth_realm"],
        auth_server=parse_obj_as(AnyHttpUrl, settings["auth_server"]),
    )
    async with client as c:
        yield c


@pytest.fixture(scope="module")
async def org_unit(gql_client: AsyncClientSession) -> UUID:
    facet = await _create_facet(gql_client, "org_unit_type")
    org_unit_type = await _create_class(gql_client, facet, "Org Unit")
    mutation = gql("""
        mutation CreateOrgUnit($org_unit_type: UUID!) {
            org_unit_create(
                input: {
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    name: "E Corp"
                    org_unit_type: $org_unit_type
                }
            ) {
                uuid
            }
        }
    """)

    res = await gql_client.execute(
        mutation, variable_values={"org_unit_type": str(org_unit_type)}
    )
    return UUID(res["org_unit_create"]["uuid"])


@pytest.fixture(scope="module")
async def address_types(gql_client: AsyncClientSession) -> dict[str, UUID]:
    """Creates some common address types."""

    facet = await _create_facet(gql_client, "address_type")
    return {
        type: await _create_class(gql_client, facet, type) for type in ["email", "dar"]
    }


async def create_address(
    gql_client: AsyncClientSession, org_unit: UUID, address_type: UUID, value: str
) -> UUID:
    mutation = gql("""
        mutation MyMutation($org_unit: UUID!, $address_type: UUID!, $value: String!) {
            address_create(
                input: {
                    org_unit: $org_unit
                    address_type: $address_type
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    value: $value
                }
            ) {
                uuid
            }
        }
    """)

    res = await gql_client.execute(
        mutation,
        variable_values={
            "org_unit": str(org_unit),
            "address_type": str(address_type),
            "value": value,
        },
    )
    return UUID(res["address_create"]["uuid"])


@pytest.mark.parametrize(
    ["address_type", "address_value"],
    [
        ("email", "gneurshk@example.com"),
        ("dar", "Gneurshkgade 42, 1. th, 0555 Gneurshkby"),
    ],
)
@pytest.mark.integration_test_no_fastramqpi
async def test_lookup_address(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    address_types: dict[str, UUID],
    address_type: str,
    address_value: str,
) -> None:
    value_uuid = await create_address(
        gql_client,
        org_unit,
        address_types[address_type],
        address_value,
    )

    addresses = helper._mo_lookup(str(value_uuid), "e/{}/details/address")
    address = one(addresses)
    print(address)
