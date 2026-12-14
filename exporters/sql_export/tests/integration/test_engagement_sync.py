# SPDX-FileCopyrightText: Magenta ApS <https://magenta.dk>
# SPDX-License-Identifier: MPL-2.0
from typing import Any
from typing import Awaitable
from typing import Callable
from uuid import UUID

import pytest
from more_itertools import one
from sqlalchemy.orm import Session

from sql_export.sql_table_defs import Engagement

from .conftest import END_DATETIME
from .conftest import LAST_DAY
from .conftest import START_DATETIME
from .conftest import VALIDITY
from .conftest import sql_to_dict


@pytest.mark.integration_test
async def test_engagement_sync(
    trigger: Callable[[], Awaitable[None]],
    org_unit_type_facet: UUID,
    org_unit_level_facet: UUID,
    engagement_type_facet: UUID,
    job_function_facet: UUID,
    create_class: Callable[[dict[str, Any]], Awaitable[str]],
    create_person: Callable[[dict[str, Any]], Awaitable[str]],
    create_org_unit: Callable[[dict[str, Any]], Awaitable[str]],
    create_engagement: Callable[[dict[str, Any]], Awaitable[str]],
    actual_state_db_session: Session,
) -> None:
    # Arrange
    engagement_type_uuid = await create_class(
        {
            "user_key": "eng_type",
            "name": "Eng Type",
            "facet_uuid": str(engagement_type_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    job_function_uuid = await create_class(
        {
            "user_key": "job_func",
            "name": "Job Func",
            "facet_uuid": str(job_function_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    unit_type_uuid = await create_class(
        {
            "user_key": "unit_type",
            "name": "Unit Type",
            "facet_uuid": str(org_unit_type_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    level_uuid = await create_class(
        {
            "user_key": "level",
            "name": "Level",
            "facet_uuid": str(org_unit_level_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )

    person_uuid = await create_person(
        {
            "cpr_number": "0202700000",
            "given_name": "Eng",
            "surname": "User",
            "user_key": "eng_user",
        }
    )
    unit_uuid = await create_org_unit(
        {
            "user_key": "eng_unit",
            "name": "Eng Unit",
            "org_unit_type": unit_type_uuid,
            "org_unit_level": level_uuid,
            "validity": VALIDITY,
        }
    )

    engagement_input = {
        "user_key": "my_eng",
        "person": person_uuid,
        "org_unit": unit_uuid,
        "engagement_type": engagement_type_uuid,
        "job_function": job_function_uuid,
        "fraction": 100,
        "validity": VALIDITY,
    }
    engagement_uuid = await create_engagement(engagement_input)

    # Act
    await trigger()

    # Assert
    eng = one(actual_state_db_session.query(Engagement).all())
    assert sql_to_dict(eng) == {
        "uuid": engagement_uuid,
        "bruger_uuid": person_uuid,
        "enhed_uuid": unit_uuid,
        "bvn": engagement_input["user_key"],
        "arbejdstidsfraktion": engagement_input["fraction"],
        "engagementstype_uuid": engagement_type_uuid,
        "engagementstype_titel": "Eng Type",
        "primærtype_uuid": None,
        "primærtype_titel": "",
        "stillingsbetegnelse_uuid": job_function_uuid,
        "stillingsbetegnelse_titel": "Job Func",
        "primær_boolean": False,
        "eksplicit_leder_uuid": None,
        "udvidelse_1": None,
        "udvidelse_2": None,
        "udvidelse_3": None,
        "udvidelse_4": None,
        "udvidelse_5": None,
        "udvidelse_6": None,
        "udvidelse_7": None,
        "udvidelse_8": None,
        "udvidelse_9": None,
        "udvidelse_10": None,
        "startdato": "2020-01-01",
        "slutdato": LAST_DAY,
        "start": START_DATETIME,
        "slut": END_DATETIME,
    }


@pytest.mark.integration_test
async def test_engagement_sync_explicit_manager(
    trigger: Callable[[], Awaitable[None]],
    org_unit_type_facet: UUID,
    org_unit_level_facet: UUID,
    engagement_type_facet: UUID,
    job_function_facet: UUID,
    manager_type_facet: UUID,
    manager_level_facet: UUID,
    responsibility_facet: UUID,
    create_class: Callable[[dict[str, Any]], Awaitable[str]],
    create_person: Callable[[dict[str, Any]], Awaitable[str]],
    create_org_unit: Callable[[dict[str, Any]], Awaitable[str]],
    create_engagement: Callable[[dict[str, Any]], Awaitable[str]],
    create_manager: Callable[[dict[str, Any]], Awaitable[str]],
    actual_state_db_session: Session,
) -> None:
    # Arrange
    engagement_type_uuid = await create_class(
        {
            "user_key": "eng_type",
            "name": "Eng Type",
            "facet_uuid": str(engagement_type_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    job_function_uuid = await create_class(
        {
            "user_key": "job_func",
            "name": "Job Func",
            "facet_uuid": str(job_function_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    unit_type_uuid = await create_class(
        {
            "user_key": "unit_type",
            "name": "Unit Type",
            "facet_uuid": str(org_unit_type_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    level_uuid = await create_class(
        {
            "user_key": "level",
            "name": "Level",
            "facet_uuid": str(org_unit_level_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    manager_type_uuid = await create_class(
        {
            "user_key": "manager_type",
            "name": "Manager Type",
            "facet_uuid": str(manager_type_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    manager_level_uuid = await create_class(
        {
            "user_key": "manager_level",
            "name": "Manager Level",
            "facet_uuid": str(manager_level_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )
    responsibility_uuid = await create_class(
        {
            "user_key": "responsibility",
            "name": "Responsibility",
            "facet_uuid": str(responsibility_facet),
            "published": "Publiceret",
            "validity": VALIDITY,
        }
    )

    unit_uuid = await create_org_unit(
        {
            "user_key": "eng_unit",
            "name": "Eng Unit",
            "org_unit_type": unit_type_uuid,
            "org_unit_level": level_uuid,
            "validity": VALIDITY,
        }
    )
    manager_person_uuid = await create_person(
        {
            "cpr_number": "0101700000",
            "given_name": "Manager",
            "surname": "User",
            "user_key": "manager_user",
        }
    )
    manager_uuid = await create_manager(
        {
            "person": manager_person_uuid,
            "org_unit": unit_uuid,
            "manager_type": manager_type_uuid,
            "manager_level": manager_level_uuid,
            "responsibility": [responsibility_uuid],
            "validity": VALIDITY,
        }
    )
    person_uuid = await create_person(
        {
            "cpr_number": "0202700000",
            "given_name": "Eng",
            "surname": "User",
            "user_key": "eng_user",
        }
    )
    engagement_uuid = await create_engagement(
        {
            "user_key": "my_eng",
            "person": person_uuid,
            "org_unit": unit_uuid,
            "engagement_type": engagement_type_uuid,
            "job_function": job_function_uuid,
            "explicit_manager": manager_uuid,
            "validity": VALIDITY,
        }
    )

    # Act
    await trigger()

    # Assert
    eng = one(actual_state_db_session.query(Engagement).all())
    assert eng.uuid == engagement_uuid
    assert eng.eksplicit_leder_uuid == manager_uuid
