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
from spinedb_api import DatabaseMapping


def test_updating_committed_list_value_updates_parameter_values(sqlite_url):
    with DatabaseMapping(sqlite_url, create=True) as db_map:
        db_map.add_entity_class(name="unit")
        db_map.add_entity(entity_class_name="unit", name="u")
        db_map.add_parameter_value_list(name="L")
        db_map.add_list_value(parameter_value_list_name="L", parsed_value="old", index=0)
        db_map.add_parameter_definition(entity_class_name="unit", name="p", parameter_value_list_name="L")
        db_map.add_parameter_value(
            entity_class_name="unit",
            parameter_definition_name="p",
            entity_byname=("u",),
            alternative_name="Base",
            parsed_value="old",
        )
        db_map.commit_session("Add test data.")
    with DatabaseMapping(sqlite_url) as db_map:
        list_value = db_map.list_value(parameter_value_list_name="L", index=0)
        list_value.update(parsed_value="new")
        value = db_map.parameter_value(
            entity_class_name="unit",
            entity_byname=("u",),
            parameter_definition_name="p",
            alternative_name="Base",
        )
        assert value["parsed_value"] == "new"


def test_updating_committed_list_value_updates_parameter_definitions(sqlite_url):
    with DatabaseMapping(sqlite_url, create=True) as db_map:
        db_map.add_entity_class(name="unit")
        db_map.add_parameter_value_list(name="L")
        db_map.add_list_value(parameter_value_list_name="L", parsed_value="old", index=0)
        db_map.add_parameter_definition(
            entity_class_name="unit", name="p", parameter_value_list_name="L", parsed_value="old"
        )
        db_map.commit_session("Add test data.")
    with DatabaseMapping(sqlite_url) as db_map:
        list_value = db_map.list_value(parameter_value_list_name="L", index=0)
        list_value.update(parsed_value="new")
        value = db_map.parameter_definition(
            entity_class_name="unit",
            name="p",
        )
        assert value["parsed_value"] == "new"


def test_updating_list_value_doesnt_modify_other_values(db_map):
    db_map.add_parameter_value_list(name="modifiable")
    db_map.add_list_value(parameter_value_list_name="modifiable", parsed_value="other", index=0)
    modifiable_list_value = db_map.add_list_value(parameter_value_list_name="modifiable", parsed_value="old", index=1)
    db_map.add_parameter_value_list(name="fixed")
    db_map.add_list_value(parameter_value_list_name="fixed", parsed_value="old", index=0)
    db_map.add_entity_class(name="unit")
    unit_listed_modifiable = db_map.add_parameter_definition(
        entity_class_name="unit", name="listed_modifiable", parameter_value_list_name="modifiable", parsed_value="other"
    )
    unit_listed_fixed = db_map.add_parameter_definition(
        entity_class_name="unit", name="listed_fixed", parameter_value_list_name="fixed", parsed_value="old"
    )
    unit_not_listed = db_map.add_parameter_definition(entity_class_name="unit", name="not_listed", parsed_value="old")
    db_map.add_entity(entity_class_name="unit", name="listed_unit_entity")
    listed_unit_entity_listed_modifiable = db_map.add_parameter_value(
        entity_class_name="unit",
        entity_byname=("listed_unit_entity",),
        parameter_definition_name="listed_modifiable",
        alternative_name="Base",
        parsed_value="other",
    )
    listed_unit_entity_listed_fixed = db_map.add_parameter_value(
        entity_class_name="unit",
        entity_byname=("listed_unit_entity",),
        parameter_definition_name="listed_fixed",
        alternative_name="Base",
        parsed_value="old",
    )
    listed_unit_entity_not_listed = db_map.add_parameter_value(
        entity_class_name="unit",
        entity_byname=("listed_unit_entity",),
        parameter_definition_name="not_listed",
        alternative_name="Base",
        parsed_value="old",
    )
    db_map.add_entity(entity_class_name="unit", name="not_listed_unit_entity")
    not_listed_unit_entity_listed_fixed = db_map.add_parameter_value(
        entity_class_name="unit",
        entity_byname=("not_listed_unit_entity",),
        parameter_definition_name="listed_fixed",
        alternative_name="Base",
        parsed_value="old",
    )
    not_listed_unit_entity_not_listed = db_map.add_parameter_value(
        entity_class_name="unit",
        entity_byname=("not_listed_unit_entity",),
        parameter_definition_name="not_listed",
        alternative_name="Base",
        parsed_value="old",
    )
    db_map.add_entity_class(name="node")
    node_listed_fixed = db_map.add_parameter_definition(
        entity_class_name="node", name="listed_fixed", parameter_value_list_name="fixed", parsed_value="old"
    )
    node_not_listed = db_map.add_parameter_definition(entity_class_name="node", name="not_listed", parsed_value="old")
    db_map.add_entity(entity_class_name="node", name="not_listed_node_entity")
    not_listed_node_entity_listed_fixed = db_map.add_parameter_value(
        entity_class_name="node",
        entity_byname=("not_listed_node_entity",),
        parameter_definition_name="listed_fixed",
        alternative_name="Base",
        parsed_value="old",
    )
    not_listed_node_entity_not_listed = db_map.add_parameter_value(
        entity_class_name="node",
        entity_byname=("not_listed_node_entity",),
        parameter_definition_name="not_listed",
        alternative_name="Base",
        parsed_value="old",
    )
    modifiable_list_value.update(parsed_value="new")
    assert unit_listed_modifiable["parsed_value"] == "other"
    assert unit_listed_fixed["parsed_value"] == "old"
    assert unit_not_listed["parsed_value"] == "old"
    assert listed_unit_entity_listed_modifiable["parsed_value"] == "other"
    assert listed_unit_entity_listed_fixed["parsed_value"] == "old"
    assert listed_unit_entity_not_listed["parsed_value"] == "old"
    assert not_listed_unit_entity_listed_fixed["parsed_value"] == "old"
    assert not_listed_unit_entity_not_listed["parsed_value"] == "old"
    assert node_listed_fixed["parsed_value"] == "old"
    assert node_not_listed["parsed_value"] == "old"
    assert not_listed_node_entity_listed_fixed["parsed_value"] == "old"
    assert not_listed_node_entity_not_listed["parsed_value"] == "old"
