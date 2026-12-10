from datetime import datetime
from typing import AsyncIterator
from typing import cast
from uuid import UUID

import pytest
from fastramqpi.ra_utils.load_settings import load_settings
from fastramqpi.raclients.graph.client import GraphQLClient
from gql import gql
from gql.client import AsyncClientSession
from more_itertools import one
from pydantic import AnyHttpUrl
from pydantic import parse_obj_as

from integrations.opus.mora_helper_shim import Address
from integrations.opus.mora_helper_shim import ManagerFunction
from integrations.opus.mora_helper_shim import MoraHelperShim

# use a module-scoped async event loop, so that we can use module-scoped async
# fixture in tests
pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest.fixture(scope="module")
def helper() -> MoraHelperShim:
    settings = load_settings()
    return MoraHelperShim(
        hostname=settings["mora.base"],
        use_cache=False,
        client_id=settings["client_id"],
        client_secret=settings["client_secret"],
        auth_realm=settings["auth_realm"],
        auth_server=settings["auth_server"],
    )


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
                    scope: "TEXT",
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
async def _address_type_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "address_type")


@pytest.fixture(scope="module")
async def email_address_type(
    gql_client: AsyncClientSession, _address_type_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _address_type_facet, "email")


@pytest.fixture(scope="module")
async def _manager_type_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "manager_type")


@pytest.fixture(scope="module")
async def boss_manager_type(
    gql_client: AsyncClientSession, _manager_type_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _manager_type_facet, "boss")


@pytest.fixture(scope="module")
async def _manager_level_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "manager_level")


@pytest.fixture(scope="module")
async def niveau_1_manager_level(
    gql_client: AsyncClientSession, _manager_level_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _manager_level_facet, "Niveau 1")


@pytest.fixture(scope="module")
async def _responsibility_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "responsibility")


@pytest.fixture(scope="module")
async def staff_responsibility(
    gql_client: AsyncClientSession, _responsibility_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _responsibility_facet, "staff")


@pytest.fixture
async def create_address(
    gql_client: AsyncClientSession,
    address_type: UUID,
    value: str,
    person: UUID,
    user_key: str,
) -> UUID:
    mutation = gql("""
        mutation MyMutation($person: UUID!, $address_type: UUID!, $value: String!, $user_key: String!) {
            address_create(
                input: {
                    person: $person
                    address_type: $address_type
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                    value: $value
                    user_key: $user_key
                }
            ) {
                uuid
            }
        }
    """)

    res = await gql_client.execute(
        mutation,
        variable_values={
            "person": str(person),
            "address_type": str(address_type),
            "value": value,
            "user_key": user_key,
        },
    )
    return UUID(res["address_create"]["uuid"])


async def create_employee(gql_client: AsyncClientSession) -> UUID:
    mutation = gql("""
        mutation CreateEmployee {
            employee_create(input: {given_name: "Gneurshk", surname: "Gronk"}) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(mutation)
    return UUID(res["employee_create"]["uuid"])


async def create_manager(
    gql_client: AsyncClientSession,
    user_key: str,
    org_unit: UUID,
    person: UUID,
    manager_type: UUID,
    manager_level: UUID,
    responsibility: UUID,
    validity_from: datetime,
    validity_to: datetime,
) -> UUID:
    mutation = gql("""
        mutation CreateManager($input: ManagerCreateInput!) {
            manager_create(input: $input) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        mutation,
        variable_values={
            "input": {
                "user_key": user_key,
                "org_unit": str(org_unit),
                "person": str(person),
                "manager_type": str(manager_type),
                "manager_level": str(manager_level),
                "responsibility": str(responsibility),
                "validity": {
                    "from": validity_from.isoformat(),
                    "to": validity_to.isoformat(),
                },
            }
        },
    )
    return UUID(res["manager_create"]["uuid"])


@pytest.mark.integration_test_no_fastramqpi
async def test_instantiate_with_env_variables(monkeypatch: pytest.MonkeyPatch):
    """Tests whether the auth settings in the MoraHelper shim are read from
    environment variables when no overrides are passed as arguments to the constructor."""

    settings = load_settings()
    monkeypatch.setenv("CLIENT_ID", settings["client_id"])
    monkeypatch.setenv("CLIENT_SECRET", settings["client_secret"])
    monkeypatch.setenv("AUTH_SERVER", settings["auth_server"])
    monkeypatch.setenv("AUTH_REALM", settings["auth_realm"])
    helper = MoraHelperShim(
        hostname=settings["mora.base"],
        use_cache=False,
    )

    # don't care about the result, as long as the request does not raise
    _ = helper.read_organisation()


@pytest.mark.integration_test_no_fastramqpi
async def test_lookup_employee_address(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    email_address_type: UUID,
) -> None:
    employee_uuid = await create_employee(gql_client)
    address_uuid = await create_address(
        gql_client,
        address_type=email_address_type,
        value="gneurshk@example.com",
        person=employee_uuid,
        user_key="employee email",
    )

    addresses = cast(
        list[Address], helper._mo_lookup(str(employee_uuid), "e/{}/details/address")
    )

    address = one(addresses)
    assert address["uuid"] == str(address_uuid)
    assert address["address_type"]["uuid"] == str(email_address_type)
    assert address["value"] == "gneurshk@example.com"
    assert address["user_key"] == "employee email"


@pytest.mark.integration_test_no_fastramqpi
async def test_lookup_employee_manager_functions(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    boss_manager_type: UUID,
    niveau_1_manager_level: UUID,
    staff_responsibility: UUID,
) -> None:
    t0 = datetime(year=2020, month=1, day=1)
    t1 = datetime(year=2030, month=1, day=1)
    t2 = datetime(year=2040, month=1, day=1)
    employee_uuid = await create_employee(gql_client)
    manager_uuid = await create_manager(
        gql_client,
        user_key="boss man",
        org_unit=org_unit,
        person=employee_uuid,
        manager_type=boss_manager_type,
        manager_level=niveau_1_manager_level,
        responsibility=staff_responsibility,
        validity_from=t0,
        validity_to=t2,
    )

    manager_functions = cast(
        list[ManagerFunction],
        helper._mo_lookup(
            str(employee_uuid), f"e/{{}}/details/manager?at={t1.isoformat()}"
        ),
    )

    manager_function = one(manager_functions)

    # TODO: got here
    print(manager_function)

    assert False
