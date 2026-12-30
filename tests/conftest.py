######################################################################################################################
# Copyright (C) 2017-2022 Spine project consortium
# Copyright Spine Database API contributors
# This file is part of Spine Database API.
# Spine Database API is free software: you can redistribute it and/or modify it under the terms of the GNU Lesser
# General Public License as published by the Free Software Foundation, either version 3 of the License, or (at your
# option) any later version. This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
# without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General
# Public License for more details. You should have received a copy of the GNU Lesser General Public License along with
# this program. If not, see <http://www.gnu.org/licenses/>.
######################################################################################################################
import pytest
from spinedb_api import DatabaseMapping
from spinedb_api.helpers import sqlite_url_string


@pytest.fixture
def db_map():
    with DatabaseMapping("sqlite://", create=True) as db_map:
        yield db_map


@pytest.fixture
def sqlite_url(tmp_path):
    yield sqlite_url_string(tmp_path / "db.sqlite")
