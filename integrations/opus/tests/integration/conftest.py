# SPDX-FileCopyrightText: Magenta ApS <https://magenta.dk>
# SPDX-License-Identifier: MPL-2.0


from collections.abc import AsyncIterator
from typing import Awaitable
from typing import Callable
from uuid import UUID

import pytest
from fastramqpi.ra_utils.load_settings import load_settings
from fastramqpi.raclients.graph.client import GraphQLClient
from gql import gql
from gql.client import AsyncClientSession
from pydantic import AnyHttpUrl
from pydantic import parse_obj_as


@pytest.fixture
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
        mutation, variable_values={"facet_uuid": facet, "user_key": user_key}
    )
    return UUID(res["class_create"]["uuid"])


@pytest.fixture
async def _address_type_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "address_type")


@pytest.fixture
async def create_address_type(
    gql_client: AsyncClientSession, _address_type_facet: UUID
) -> Callable[[str], Awaitable[UUID]]:
    async def inner(user_key: str):
        return await _create_class(gql_client, _address_type_facet, user_key)

    return inner


@pytest.fixture
async def create_address(
    gql_client: AsyncClientSession,
) -> Callable[[UUID, str], Awaitable[UUID]]:
    mutation = gql("""
        mutation MyMutation($address_type: UUID!, $value: String!) {
            address_create(
                input: {
                    address_type: $address_type
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    value: $value
                }
            ) {
                uuid
            }
        }
    """)

    async def inner(address_type: UUID, value: str) -> UUID:
        res = await gql_client.execute(
            mutation,
            variable_values={
                "address_type": address_type,
                "value": value,
            },
        )
        return UUID(res["address_create"]["uuid"])

    return inner
