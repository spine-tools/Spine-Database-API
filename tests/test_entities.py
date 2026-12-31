######################################################################################################################
# Copyright (C) 2017-2022 Spine project consortium
# Copyright Spine Database API contributors
# This file is part of Spine Database API.
# Spine Toolbox is free software: you can redistribute it and/or modify it under the terms of the GNU Lesser General
# Public License as published by the Free Software Foundation, either version 3 of the License, or (at your option)
# any later version. This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
# without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General
# Public License for more details. You should have received a copy of the GNU Lesser General Public License along with
# this program. If not, see <http://www.gnu.org/licenses/>.
######################################################################################################################
import pytest
from spinedb_api import SpineDBAPIError


def test_updating_relationship_class_dimension_does_not_create_ghost_entities(db_map):
    dimension_class = db_map.add_entity_class(name="unit")
    db_map.add_entity_class(name="node")
    db_map.add_entity(entity_class_name="unit", name="u")
    db_map.add_entity(entity_class_name="node", name="n")
    relationship_class = db_map.add_entity_class(name="unit__to_node", dimension_name_list=("unit", "node"))
    db_map.add_entity(entity_class_name="unit__to_node", element_name_list=("u", "n"))
    dimension_class.update(description="A unit.")
    relationship_class.update(name="renamed_relationship")
    with pytest.raises(SpineDBAPIError):
        db_map.entity(entity_class_name="unit__to_node", name="u__n")
    db_map.add_entity_class(name="unit__to_node", dimension_name_list=("unit", "node"))
    db_map.add_entity(entity_class_name="unit__to_node", element_name_list=("u", "n"))
    assert db_map.entity(entity_class_name="unit__to_node", entity_byname=("u", "n"))["name"] == "u__n"
