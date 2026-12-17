from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from typing import AsyncIterator
from typing import cast
from uuid import UUID
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from fastramqpi.ra_utils.load_settings import load_settings
from fastramqpi.raclients.graph.client import GraphQLClient
from gql import gql
from gql.client import AsyncClientSession
from more_itertools import one
from pydantic import AnyHttpUrl
from pydantic import parse_obj_as

from integrations.opus.mora_helper_shim import Address
from integrations.opus.mora_helper_shim import CreateAddressPayload
from integrations.opus.mora_helper_shim import CreateEmployeePayload
from integrations.opus.mora_helper_shim import CreateEngagementPayload
from integrations.opus.mora_helper_shim import CreateItUserPayload
from integrations.opus.mora_helper_shim import CreateManagerPayload
from integrations.opus.mora_helper_shim import CreateOrgUnitPayload
from integrations.opus.mora_helper_shim import EditAddressPayload
from integrations.opus.mora_helper_shim import EditAddressPayloadData
from integrations.opus.mora_helper_shim import EditEngagementPayload
from integrations.opus.mora_helper_shim import EditItUserPayload
from integrations.opus.mora_helper_shim import EditManagerPayload
from integrations.opus.mora_helper_shim import EditOrgUnitPayload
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
async def _org_unit_type_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "org_unit_type")


@pytest.fixture(scope="module")
async def org_unit_type(
    gql_client: AsyncClientSession, _org_unit_type_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _org_unit_type_facet, "Org Unit")


@pytest.fixture(scope="module")
async def org_unit(gql_client: AsyncClientSession, org_unit_type: UUID) -> UUID:
    mutation = gql("""
        mutation CreateOrgUnit($org_unit_type: UUID!) {
            org_unit_create(
                input: {
                    # open-ended validity: the service API validates that the
                    # validity of anything attached to the unit (engagements,
                    # managers, sub-units, ...) is contained in the unit's own
                    # validity, so an open-ended unit allows open-ended details
                    validity: {from: "2000-01-01", to: null}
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
async def org(gql_client: AsyncClientSession) -> UUID:
    # org is deprecated, but the /service API expects it
    query = gql("""
        query GetOrg {
            org {
                uuid
            }
        }
    """)
    res = await gql_client.execute(query)
    return UUID(res["org"]["uuid"])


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


@pytest.fixture(scope="module")
async def _visibility_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "visibility")


@pytest.fixture(scope="module")
async def internal_visibility(
    gql_client: AsyncClientSession, _visibility_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _visibility_facet, "Intern")


@pytest.fixture(scope="module")
async def _engagement_type_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "engagement_type")


@pytest.fixture(scope="module")
async def employment_engagement_type(
    gql_client: AsyncClientSession, _engagement_type_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _engagement_type_facet, "Ansat")


@pytest.fixture(scope="module")
async def _job_function_facet(gql_client: AsyncClientSession) -> UUID:
    return await _create_facet(gql_client, "engagement_job_function")


@pytest.fixture(scope="module")
async def consultant_job_function(
    gql_client: AsyncClientSession, _job_function_facet: UUID
) -> UUID:
    return await _create_class(gql_client, _job_function_facet, "Konsulent")


@pytest.fixture(scope="module")
async def opus_itsystem(gql_client: AsyncClientSession) -> UUID:
    mutation = gql("""
        mutation CreateItSystem {
            itsystem_create(
                input: {
                    user_key: "Opus"
                    name: "Opus"
                    validity: {from: "2000-01-01", to: "2100-01-01"}
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(mutation)
    return UUID(res["itsystem_create"]["uuid"])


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
    validity_to: datetime | None,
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
                    "to": validity_to.isoformat() if validity_to is not None else None,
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
@pytest.mark.parametrize("to_date", [datetime(year=2040, month=1, day=1), None])
async def test_lookup_employee_manager_functions(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    boss_manager_type: UUID,
    niveau_1_manager_level: UUID,
    staff_responsibility: UUID,
    to_date: datetime | None,
) -> None:
    t0 = datetime(year=2020, month=1, day=1)
    t1 = datetime(year=2030, month=1, day=1)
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
        validity_to=to_date,
    )

    manager_functions = cast(
        list[ManagerFunction],
        helper._mo_lookup(
            str(employee_uuid), f"e/{{}}/details/manager?at={t1.isoformat()}"
        ),
    )
    manager_function = one(manager_functions)

    assert manager_function["manager_level"]["uuid"] == str(niveau_1_manager_level)
    assert manager_function["manager_type"]["uuid"] == str(boss_manager_type)
    assert manager_function["org_unit"]["uuid"] == str(org_unit)
    assert manager_function["person"]["uuid"] == str(employee_uuid)
    assert one(manager_function["responsibility"])["uuid"] == str(staff_responsibility)
    assert manager_function["user_key"] == "boss man"
    assert manager_function["uuid"] == str(manager_uuid)
    assert manager_function["validity"]["from"] == t0.date().isoformat()

    if to_date is not None:
        assert (
            manager_function["validity"]["to"]
            == (to_date - timedelta(days=1)).date().isoformat()
        )
    else:
        assert manager_function["validity"]["to"] is None


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize(
    "to_date,has_visibility",
    [
        (date(year=2040, month=1, day=1), False),
        (date(year=2040, month=1, day=1), True),
        (None, False),
        (None, True),
    ],
)
async def test_create_address_with_org_unit(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org: UUID,
    org_unit: UUID,
    email_address_type: UUID,
    internal_visibility: UUID,
    to_date: date | None,
    has_visibility: bool,
):
    from_date = date(year=2020, month=1, day=1)
    payload: CreateAddressPayload = {
        "type": "address",
        "org": {"uuid": str(org)},
        "org_unit": {"uuid": str(org_unit)},
        "address_type": {"uuid": str(email_address_type)},
        "value": "info@example.com",
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
        "visibility": {"uuid": str(internal_visibility)} if has_visibility else None,
    }

    response = helper._mo_post("details/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    address_uuid = response.json()
    query = gql("""
        query GetAddress($uuid: UUID!) {
            addresses(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        org_unit_response {
                            uuid
                        }
                        address_type_response {
                            uuid
                        }
                        visibility_response {
                            uuid
                        }
                        value
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": address_uuid})
    res = res["addresses"]["objects"][0]["validities"][0]
    assert res["org_unit_response"]["uuid"] == str(org_unit)
    assert res["address_type_response"]["uuid"] == str(email_address_type)
    if has_visibility:
        assert res["visibility_response"]["uuid"] == str(internal_visibility)
    else:
        assert res["visibility_response"] is None
    assert res["value"] == "info@example.com"
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize(
    "to_date,has_visibility",
    [
        (date(year=2040, month=1, day=1), False),
        (date(year=2040, month=1, day=1), True),
        (None, False),
        (None, True),
    ],
)
async def test_create_address_with_person(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org: UUID,
    email_address_type: UUID,
    internal_visibility: UUID,
    to_date: date | None,
    has_visibility: bool,
):
    # sets the "person" field on the payload, rather than the "org_unit" field
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)
    payload: CreateAddressPayload = {
        "type": "address",
        "org": {"uuid": str(org)},
        "person": {"uuid": str(employee_uuid)},
        "address_type": {"uuid": str(email_address_type)},
        "value": "gneurshk@example.com",
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
        "visibility": {"uuid": str(internal_visibility)} if has_visibility else None,
    }

    response = helper._mo_post("details/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    address_uuid = response.json()
    query = gql("""
        query GetAddress($uuid: UUID!) {
            addresses(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        person_response {
                            uuid
                        }
                        address_type_response {
                            uuid
                        }
                        visibility_response {
                            uuid
                        }
                        value
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": address_uuid})
    res = res["addresses"]["objects"][0]["validities"][0]
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["address_type_response"]["uuid"] == str(email_address_type)
    if has_visibility:
        assert res["visibility_response"]["uuid"] == str(internal_visibility)
    else:
        assert res["visibility_response"] is None
    assert res["value"] == "gneurshk@example.com"
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_create_engagement(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    employment_engagement_type: UUID,
    consultant_job_function: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)
    payload: CreateEngagementPayload = {
        "type": "engagement",
        "org_unit": {"uuid": str(org_unit)},
        "person": {"uuid": str(employee_uuid)},
        "job_function": {"uuid": str(consultant_job_function)},
        "engagement_type": {"uuid": str(employment_engagement_type)},
        "user_key": "1234",
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
    }

    response = helper._mo_post("details/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    engagement_uuid = response.json()
    query = gql("""
        query GetEngagement($uuid: UUID!) {
            engagements(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        org_unit_response {
                            uuid
                        }
                        person_response {
                            uuid
                        }
                        job_function_response {
                            uuid
                        }
                        engagement_type_response {
                            uuid
                        }
                        validity {
                            from
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": engagement_uuid})
    res = res["engagements"]["objects"][0]["validities"][0]
    assert res["user_key"] == "1234"
    assert res["org_unit_response"]["uuid"] == str(org_unit)
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["job_function_response"]["uuid"] == str(consultant_job_function)
    assert res["engagement_type_response"]["uuid"] == str(employment_engagement_type)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_create_it_user(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    opus_itsystem: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)
    payload: CreateItUserPayload = {
        "type": "it",
        "user_key": "gneurshk",
        "itsystem": {"uuid": str(opus_itsystem)},
        "person": {"uuid": str(employee_uuid)},
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
    }

    response = helper._mo_post("details/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    ituser_uuid = response.json()
    query = gql("""
        query GetITUser($uuid: UUID!) {
            itusers(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        person_response {
                            uuid
                        }
                        itsystem_response {
                            uuid
                        }
                        validity {
                            from
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": ituser_uuid})
    res = res["itusers"]["objects"][0]["validities"][0]
    assert res["user_key"] == "gneurshk"
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["itsystem_response"]["uuid"] == str(opus_itsystem)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_create_manager(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    boss_manager_type: UUID,
    niveau_1_manager_level: UUID,
    staff_responsibility: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)
    payload: CreateManagerPayload = {
        "type": "manager",
        "user_key": "boss man",
        "org_unit": {"uuid": str(org_unit)},
        "person": {"uuid": str(employee_uuid)},
        "manager_type": {"uuid": str(boss_manager_type)},
        "manager_level": {"uuid": str(niveau_1_manager_level)},
        "responsibility": [{"uuid": str(staff_responsibility)}],
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
    }

    response = helper._mo_post("details/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    manager_uuid = response.json()
    query = gql("""
        query GetManager($uuid: UUID!) {
            managers(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        org_unit_response {
                            uuid
                        }
                        person_response {
                            uuid
                        }
                        manager_type_response {
                            uuid
                        }
                        manager_level_response {
                            uuid
                        }
                        responsibilities_response {
                            objects {
                                uuid
                            }
                        }
                        validity {
                            from
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": manager_uuid})
    res = res["managers"]["objects"][0]["validities"][0]
    assert res["user_key"] == "boss man"
    assert res["org_unit_response"]["uuid"] == str(org_unit)
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["manager_type_response"]["uuid"] == str(boss_manager_type)
    assert res["manager_level_response"]["uuid"] == str(niveau_1_manager_level)
    assert one(res["responsibilities_response"]["objects"])["uuid"] == str(
        staff_responsibility
    )
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("has_uuid", [False, True])
async def test_create_employee(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org: UUID,
    has_uuid: bool,
):
    payload: CreateEmployeePayload = {
        "givenname": "Gneurshk",
        "surname": "Gronk",
        # not a real CPR number
        "cpr_no": "0101500000",
        "org": {"uuid": str(org)},
    }
    supplied_uuid = uuid4()
    if has_uuid:
        payload["uuid"] = str(supplied_uuid)

    response = helper._mo_post("e/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    employee_uuid = UUID(response.json())
    if has_uuid:
        assert employee_uuid == supplied_uuid

    query = gql("""
        query GetEmployee($uuid: UUID!) {
            persons(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        uuid
                        given_name
                        surname
                        cpr_number
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(employee_uuid)})
    res = res["persons"]["objects"][0]["validities"][0]
    assert res["uuid"] == str(employee_uuid)
    assert res["given_name"] == "Gneurshk"
    assert res["surname"] == "Gronk"
    assert res["cpr_number"] == "0101500000"


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_create_org_unit(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    org_unit_type: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    unit_uuid = uuid4()
    payload: CreateOrgUnitPayload = {
        "uuid": str(unit_uuid),
        "user_key": "1234",
        "name": "Human Resources",
        "parent": {"uuid": str(org_unit)},
        "org_unit_type": {"uuid": str(org_unit_type)},
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
    }

    response = helper._mo_post("ou/create", payload)
    response.raise_for_status()

    assert response.status_code == 201

    query = gql("""
        query GetOrgUnit($uuid: UUID!) {
            org_units(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        uuid
                        user_key
                        name
                        parent_response {
                            uuid
                        }
                        unit_type_response {
                            uuid
                        }
                        validity {
                            from
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(unit_uuid)})
    res = res["org_units"]["objects"][0]["validities"][0]
    assert res["uuid"] == str(unit_uuid)
    assert res["user_key"] == "1234"
    assert res["name"] == "Human Resources"
    assert res["parent_response"]["uuid"] == str(org_unit)
    assert res["unit_type_response"]["uuid"] == str(org_unit_type)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize(
    "to_date,has_visibility",
    [
        (date(year=2040, month=1, day=1), False),
        (date(year=2040, month=1, day=1), True),
        (None, False),
        (None, True),
    ],
)
async def test_edit_address(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    email_address_type: UUID,
    internal_visibility: UUID,
    to_date: date | None,
    has_visibility: bool,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)

    # set up an address to edit, using a gql mutation
    create_mutation = gql("""
        mutation CreateAddress($person: UUID!, $address_type: UUID!) {
            address_create(
                input: {
                    person: $person
                    address_type: $address_type
                    validity: {from: "2020-01-01", to: null}
                    value: "gneurshk@example.com"
                    user_key: "employee email"
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_mutation,
        variable_values={
            "person": str(employee_uuid),
            "address_type": str(email_address_type),
        },
    )
    address_uuid = UUID(res["address_create"]["uuid"])

    data: EditAddressPayloadData = {
        "validity": {
            "from": from_date.isoformat(),
            "to": to_date.isoformat() if to_date is not None else None,
        },
        "value": "gneurshk@gneurshkcorp.example",
        "address_type": {"uuid": str(email_address_type)},
    }
    if has_visibility:
        data["visibility"] = {"uuid": str(internal_visibility)}

    payload: EditAddressPayload = {
        "type": "address",
        "uuid": str(address_uuid),
        "data": data,
    }

    response = helper._mo_post("details/edit", payload)
    response.raise_for_status()

    assert response.status_code == 200

    query = gql("""
        query GetAddress($uuid: UUID!) {
            addresses(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        address_type_response {
                            uuid
                        }
                        visibility_response {
                            uuid
                        }
                        value
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(address_uuid)})
    # an edit raises a new registration, so we expect exactly one validity
    res = one(res["addresses"]["objects"][0]["validities"])
    assert res["value"] == "gneurshk@gneurshkcorp.example"
    assert res["address_type_response"]["uuid"] == str(email_address_type)
    if has_visibility:
        assert res["visibility_response"]["uuid"] == str(internal_visibility)
    else:
        assert res["visibility_response"] is None
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )
    # the service API takes an inclusive end date, while graphql returns an
    # exclusive end datetime, so we only assert whether an end date is set
    if to_date is not None:
        assert res["validity"]["to"] is not None
    else:
        assert res["validity"]["to"] is None


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_edit_engagement(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    org_unit_type: UUID,
    employment_engagement_type: UUID,
    consultant_job_function: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)

    # set up an org unit to move the engagement to, using a gql mutation
    create_org_unit_mutation = gql("""
        mutation CreateOrgUnit($parent: UUID!, $org_unit_type: UUID!) {
            org_unit_create(
                input: {
                    parent: $parent
                    org_unit_type: $org_unit_type
                    validity: {from: "2000-01-01", to: null}
                    name: "Gneurshk Corp"
                    user_key: "5678"
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_org_unit_mutation,
        variable_values={
            "parent": str(org_unit),
            "org_unit_type": str(org_unit_type),
        },
    )
    new_org_unit = UUID(res["org_unit_create"]["uuid"])

    # set up an engagement to edit, using a gql mutation
    create_mutation = gql("""
        mutation CreateEngagement(
            $person: UUID!,
            $org_unit: UUID!,
            $engagement_type: UUID!,
            $job_function: UUID!
        ) {
            engagement_create(
                input: {
                    person: $person
                    org_unit: $org_unit
                    engagement_type: $engagement_type
                    job_function: $job_function
                    user_key: "1234"
                    validity: {from: "2020-01-01", to: null}
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_mutation,
        variable_values={
            "person": str(employee_uuid),
            "org_unit": str(org_unit),
            "engagement_type": str(employment_engagement_type),
            "job_function": str(consultant_job_function),
        },
    )
    engagement_uuid = UUID(res["engagement_create"]["uuid"])

    payload: EditEngagementPayload = {
        "type": "engagement",
        "uuid": str(engagement_uuid),
        "data": {
            "engagement_type": {"uuid": str(employment_engagement_type)},
            "job_function": {"uuid": str(consultant_job_function)},
            # the edit moves the engagement to another org unit
            "org_unit": {"uuid": str(new_org_unit)},
            "validity": {
                "from": from_date.isoformat(),
                "to": to_date.isoformat() if to_date is not None else None,
            },
        },
    }

    response = helper._mo_post("details/edit", payload)
    response.raise_for_status()

    assert response.status_code == 200

    query = gql("""
        query GetEngagement($uuid: UUID!) {
            engagements(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        org_unit_response {
                            uuid
                        }
                        person_response {
                            uuid
                        }
                        job_function_response {
                            uuid
                        }
                        engagement_type_response {
                            uuid
                        }
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(
        query, variable_values={"uuid": str(engagement_uuid)}
    )
    # an edit raises a new registration, so we expect exactly one validity
    res = one(res["engagements"]["objects"][0]["validities"])
    assert res["user_key"] == "1234"
    assert res["org_unit_response"]["uuid"] == str(new_org_unit)
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["job_function_response"]["uuid"] == str(consultant_job_function)
    assert res["engagement_type_response"]["uuid"] == str(employment_engagement_type)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )
    # the service API takes an inclusive end date, while graphql returns an
    # exclusive end datetime, so we only assert whether an end date is set
    if to_date is not None:
        assert res["validity"]["to"] is not None
    else:
        assert res["validity"]["to"] is None


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_edit_it_user(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    opus_itsystem: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)

    # set up an it user to edit, using a gql mutation
    create_mutation = gql("""
        mutation CreateITUser($person: UUID!, $itsystem: UUID!) {
            ituser_create(
                input: {
                    person: $person
                    itsystem: $itsystem
                    user_key: "gneurshk"
                    validity: {from: "2020-01-01", to: null}
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_mutation,
        variable_values={
            "person": str(employee_uuid),
            "itsystem": str(opus_itsystem),
        },
    )
    ituser_uuid = UUID(res["ituser_create"]["uuid"])

    payload: EditItUserPayload = {
        "type": "it",
        "uuid": str(ituser_uuid),
        "data": {
            "user_key": "ggronk",
            "validity": {
                "from": from_date.isoformat(),
                "to": to_date.isoformat() if to_date is not None else None,
            },
        },
    }

    response = helper._mo_post("details/edit", payload)
    response.raise_for_status()

    assert response.status_code == 200

    query = gql("""
        query GetITUser($uuid: UUID!) {
            itusers(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        person_response {
                            uuid
                        }
                        itsystem_response {
                            uuid
                        }
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(ituser_uuid)})
    # an edit raises a new registration, so we expect exactly one validity
    res = one(res["itusers"]["objects"][0]["validities"])
    assert res["user_key"] == "ggronk"
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["itsystem_response"]["uuid"] == str(opus_itsystem)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )
    # the service API takes an inclusive end date, while graphql returns an
    # exclusive end datetime, so we only assert whether an end date is set
    if to_date is not None:
        assert res["validity"]["to"] is not None
    else:
        assert res["validity"]["to"] is None


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_edit_manager(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    org_unit_type: UUID,
    boss_manager_type: UUID,
    niveau_1_manager_level: UUID,
    staff_responsibility: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)
    employee_uuid = await create_employee(gql_client)

    # set up an org unit to move the manager to, using a gql mutation
    create_org_unit_mutation = gql("""
        mutation CreateOrgUnit($parent: UUID!, $org_unit_type: UUID!) {
            org_unit_create(
                input: {
                    parent: $parent
                    org_unit_type: $org_unit_type
                    validity: {from: "2000-01-01", to: null}
                    name: "Gneurshk Management"
                    user_key: "9012"
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_org_unit_mutation,
        variable_values={
            "parent": str(org_unit),
            "org_unit_type": str(org_unit_type),
        },
    )
    new_org_unit = UUID(res["org_unit_create"]["uuid"])

    # set up a manager to edit, using a gql mutation
    create_mutation = gql("""
        mutation CreateManager(
            $person: UUID!,
            $org_unit: UUID!,
            $manager_type: UUID!,
            $manager_level: UUID!,
            $responsibility: [UUID!]!
        ) {
            manager_create(
                input: {
                    person: $person
                    org_unit: $org_unit
                    manager_type: $manager_type
                    manager_level: $manager_level
                    responsibility: $responsibility
                    user_key: "boss man"
                    validity: {from: "2020-01-01", to: null}
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_mutation,
        variable_values={
            "person": str(employee_uuid),
            "org_unit": str(org_unit),
            "manager_type": str(boss_manager_type),
            "manager_level": str(niveau_1_manager_level),
            "responsibility": [str(staff_responsibility)],
        },
    )
    manager_uuid = UUID(res["manager_create"]["uuid"])

    payload: EditManagerPayload = {
        "type": "manager",
        "uuid": str(manager_uuid),
        "data": {
            # the edit moves the manager to another org unit
            "org_unit": {"uuid": str(new_org_unit)},
            "person": {"uuid": str(employee_uuid)},
            "manager_type": {"uuid": str(boss_manager_type)},
            "manager_level": {"uuid": str(niveau_1_manager_level)},
            "responsibility": [  # OPUS will never give more than one
                {"uuid": str(staff_responsibility)}
            ],
            "validity": {
                "from": from_date.isoformat(),
                "to": to_date.isoformat() if to_date is not None else None,
            },
        },
    }

    response = helper._mo_post("details/edit", payload)
    response.raise_for_status()

    assert response.status_code == 200

    query = gql("""
        query GetManager($uuid: UUID!) {
            managers(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        user_key
                        org_unit_response {
                            uuid
                        }
                        person_response {
                            uuid
                        }
                        manager_type_response {
                            uuid
                        }
                        manager_level_response {
                            uuid
                        }
                        responsibilities_response {
                            objects {
                                uuid
                            }
                        }
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(manager_uuid)})
    # an edit raises a new registration, so we expect exactly one validity
    res = one(res["managers"]["objects"][0]["validities"])
    assert res["user_key"] == "boss man"
    assert res["org_unit_response"]["uuid"] == str(new_org_unit)
    assert res["person_response"]["uuid"] == str(employee_uuid)
    assert res["manager_type_response"]["uuid"] == str(boss_manager_type)
    assert res["manager_level_response"]["uuid"] == str(niveau_1_manager_level)
    assert one(res["responsibilities_response"]["objects"])["uuid"] == str(
        staff_responsibility
    )
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )
    # the service API takes an inclusive end date, while graphql returns an
    # exclusive end datetime, so we only assert whether an end date is set
    if to_date is not None:
        assert res["validity"]["to"] is not None
    else:
        assert res["validity"]["to"] is None


@pytest.mark.integration_test_no_fastramqpi
@pytest.mark.parametrize("to_date", [date(year=2040, month=1, day=1), None])
async def test_edit_org_unit(
    gql_client: AsyncClientSession,
    helper: MoraHelperShim,
    org_unit: UUID,
    org_unit_type: UUID,
    to_date: date | None,
):
    from_date = date(year=2020, month=1, day=1)

    # set up an org unit to edit, using a gql mutation
    create_mutation = gql("""
        mutation CreateOrgUnit($parent: UUID!, $org_unit_type: UUID!) {
            org_unit_create(
                input: {
                    parent: $parent
                    org_unit_type: $org_unit_type
                    validity: {from: "2020-01-01", to: null}
                    name: "Human Resources"
                    user_key: "1234"
                }
            ) {
                uuid
            }
        }
    """)
    res = await gql_client.execute(
        create_mutation,
        variable_values={
            "parent": str(org_unit),
            "org_unit_type": str(org_unit_type),
        },
    )
    unit_uuid = UUID(res["org_unit_create"]["uuid"])

    # note: for org units the uuid goes inside "data", rather than at the
    # top level of the payload, unlike the other detail types
    payload: EditOrgUnitPayload = {
        "type": "org_unit",
        "data": {
            "uuid": str(unit_uuid),
            "user_key": "1234",
            "name": "Human Resources Department",
            "parent": {"uuid": str(org_unit)},
            "org_unit_type": {"uuid": str(org_unit_type)},
            "validity": {
                "from": from_date.isoformat(),
                "to": to_date.isoformat() if to_date is not None else None,
            },
        },
    }

    response = helper._mo_post("details/edit", payload)
    response.raise_for_status()

    assert response.status_code == 200

    query = gql("""
        query GetOrgUnit($uuid: UUID!) {
            org_units(filter: {uuids: [$uuid]}) {
                objects {
                    validities {
                        uuid
                        user_key
                        name
                        parent_response {
                            uuid
                        }
                        unit_type_response {
                            uuid
                        }
                        validity {
                            from
                            to
                        }
                    }
                }
            }
        }
    """)
    res = await gql_client.execute(query, variable_values={"uuid": str(unit_uuid)})
    # an edit raises a new registration, so we expect exactly one validity
    res = one(res["org_units"]["objects"][0]["validities"])
    assert res["uuid"] == str(unit_uuid)
    assert res["user_key"] == "1234"
    assert res["name"] == "Human Resources Department"
    assert res["parent_response"]["uuid"] == str(org_unit)
    assert res["unit_type_response"]["uuid"] == str(org_unit_type)
    assert (
        # while service API takes a naive date, graphql returns an ISO datetime,
        # defaulting to Europe/Copenhagen
        res["validity"]["from"]
        == datetime.combine(
            date=from_date, time=time(0, 0, 0), tzinfo=ZoneInfo("Europe/Copenhagen")
        ).isoformat()
    )
    # the service API takes an inclusive end date, while graphql returns an
    # exclusive end datetime, so we only assert whether an end date is set
    if to_date is not None:
        assert res["validity"]["to"] is not None
    else:
        assert res["validity"]["to"] is None
