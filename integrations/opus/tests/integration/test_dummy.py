# SPDX-FileCopyrightText: Magenta ApS <https://magenta.dk>
# SPDX-License-Identifier: MPL-2.0

import pytest


@pytest.mark.integration_test_no_fastramqpi
def test_dummy():
    assert True
