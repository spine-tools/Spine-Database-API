# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [unreleased]

### Added

- Added a new exception `ItemExists` which is raised when adding an item
  while database mapping already has an item with the same unique key.

### Changed

- `arrow_value.from_database()` now properly masks index columns for uneven Maps
  instead of using a union array with null array as child to represent the missing indices.
- `DatabaseMapping.add_or_update()` now raises `SpineDBAPIError` for failed adds/updates more often
  covering some corner cases.
- `import_data()` now returns error messages when updating an item fails
  instead of silently ignoring the error in some corner cases.

### Deprecated

### Removed

### Fixed

### Security

## [0.36.8]

### Added

- Added `DatabaseMapping.scenario_filter()` convenience method which returns scenario name
  if scenario filter has been applied to the database mapping.
  Otherwise, it returns `None`.
- Added `DatabaseMapping.is_committed()` method which returns `True`
  if all changes have been committed to the database.

### Removed

- Support for Python 3.10 has been removed as it has reached its end-of-life.

## [0.36.7]

### Fixed

- Close database mappings in the correct thread when shutting down Spine DB Server.
- Fixed an issue when rolling back item updates.
- Other minor fixes, also in documentation.

## [0.36.6]

### Added

- Added a context manager `spinedb_api.spine_db_client.lock_db` for locking database mappings
  under DB server, i.e. when executing Python scripts in Spine Toolbox.

## [0.36.5]

### Added

- Added `parameter_group` table. A parameter group has a name, a color (6-digit HEX color code) and priority.
  Any parameter definition can belong to a single group.
  Parameter groups are meant to gather connected parameters together.
  As such, they are meant for visual cue only and do not have any other semantic meaning.
- Added the missing `import_entity_metadata()` and `import_parameter_value_metadata()`.
  Note, that the semantics of metadata imports have changed, see the Changed section below.
- Added missing `export_metadata()`, `export_entity_metadata()` and `export_parameter_value_metadata()` functions
  to `export_functions` module.
- A new experimental module `spinedb_api.scenario_recipes` contains functions to support complex scenario generation
  from sets of alternatives.

### Changed

- **Breaking change**: `import_metadata()` and `import_*_metadata()` functions now work like all other import functions:
  metadata is entered as separate name and value fields.
  *JSON metadata blobs are not supported anymore.*
  For example, this does *not* work anymore:

  ```python
  import_metadata(['{"author": "Sorbus Aucuparia"}'])
  ```

  The above should be replaced by this:

  ```python
  import_metadata([("author", "Sorbus Aucuparia")])
  ```

## [0.36.3]

### Changed

- It is again possible to commit to filtered databases.
- Simplified time period definitions in time patterns:
  equal lower and upper bounds can now be combined, e.g `M8-8` can now be shortened to `M8`.
- Removing the alternative at id 1 (the 'Base' alternative) is now allowed.

## [0.36.2] 

### Changed

- Committing to filtered databases has been disabled as we currently cannot guarantee 
  that the operation will be successful.

## [0.36.1]

### Added

- `parameter_value_list` items now have a field `parsed_value_list` which contains the list of parsed list values,
  sorted by index. For example, if a value list `answers` contains values `yes` and `no`, then 

```python
answers = db_map.parameter_value_list(name="answers")
assert answers["parsed_value_list"] == ["yes", "no"]  
```

## [0.36.0]

### Changed

- `spinedb_api` now requires SLQAlchemy 2.0.
  Things should work as before, except
  if you are using an SQLite database backed by temporary file or a file in temporary directory,
  you may need to call `db_map.engine.dispose()` before the SQLite file gets removed.
- The 'alternatives' filter now assumes the alternatives in the filter are given in ascending rank order,
  and then follows a similar logic as the 'scenario' filter where alternatives with higher ranks are prioritized.
  This is to disambiguate a case where one entity was active in, say, alternative A, and inactive in alternative B,
  and the user specified an 'alternatives' filter that included both A and B.

## [0.35.1]

### Added

- Added caching to export mappings.

## [0.35.0]

### Removed

- Removed support for Python 3.9.

## [0.34.3]

### Changed

- ``DatabaseMapping.add_metadata()``, ``DatabaseMapping.add_entity_metadata()``, ``DatabaseMapping.add_parameter_value_metadata()``
  as well as the corresponding ``remove_*``, ``update_*`` and ``add_or_update_*`` methods now work as the other "singular"
  methods like ``DatabaseMapping.add_entity()``.
  Previously, the methods would work on multiple items at once like ``DatabaseMapping.add_entities()``.
  The new "plural" versions have ``_items`` at the end of the method name:
  ``DatabaseMapping.add_metadata_items()``, ``DatabaseMapping.update_metadata_items()`` etc.

## [0.34.2]

### Changed

- `DatabaseMapping.fetch_all()` now returns the fetched items as instances of `PublicItem`.

## [0.34.1]

### Fixed

- Fixed a bug in `datapackage_reader`.

## [0.34.0]

### Added

- Added `item()` method to `DatabaseMapping` that supersedes `get_item()`.
  The new method takes `MappedTable` instance instead of item type,
  returns a single `PublicItem`,
  raises `SpineDBAPIError` on errors
  and does not support legacy item types like objects or relationships.
- Added convenience methods such as `entity()` and `entity_class()` that
  supersede the `get_entity_item()` etc. methods.
- Added `find()` method to `DatabaseMapping` that supersedes `get_items()`.
  Its convenience methods are `find_entities()`, `find_entity_classes()` etc.
  Also, searching with `Asterisk` is supported.
- Added `add()` and convenience methods to `DatabaseMapping` that supersede `add_item()`.
- Added `update()` and convenience methods to `DatabaseMapping` that supersede `update_item()`.
- Added `remove()` and convenience methods to `DatabaseMapping` that supersede `remove_item()`.
- Added `add_or_update()` and convenience methods to `DatabaseMapping` that supersede `add_update_item()`.
- Entity's location data and shape polygon (as GeoJSON feature) can now be stored in the `entity_location` table.
  The main entry point to the data is via `EntityItems`'s `lat`, `lon`, `alt`, `shape_name` and `shape_blob`
  fields.

### Changed

- `PublicItem.add()`, `PublicItem.update()` and `PublicItem.remove()` do not return an error anymore.
  Instead, they raise `SpineDBAPIError`.
- Many modules and classes in `spinedb_api.spine_io.importer` have been renamed for consistency: 'connector'
  is now 'reader'.

### Fixed

- `export_functions` now correctly exports `entity_byname` for compound classes.
  It used to export `element_name_list` which is incompatible with `import_functions`.

## [0.33.0]

### Changed

- **Breaking change:** The required SQLAlchemy version is now 1.4.
  - The low-level query interface of `DatabaseMapping` (`entity_sq`, `alternative_sq`,...)
    now return proper SQLAlchemy 1.4 `Result` objects.
  - Using `DatabaseMapping` as a context manager (e.g. with the `with` statement)
    now opens and closes a session.
  - With the higher-level interface (`get_item()`, `add_item()`,...),
    the session is opened automatically as needed.
  - The low-level query interface requires the session to be opened manually,
    i.e. all queries must be done inside a `with` block.
  - All locking primitives have been removed from `DatabaseMapping`.
    Clients are now responsible for preventing race conditions, deadlocks
    and other multithreading/multiprocessing issues.

### Added

- Support for Python 3.13.
- Experimental and incomplete [Pandas](pandas.pydata.org) dataframe support added
  in the form of a new module `dataframes`. See the module documentation for more.
- Experimental and incomplete [Arrow](arrow.apache.org) support added in the form of `arrow_value` module.
- It is now possible to use the `parsed_value` field when adding or updating
  parameter definition, paramater value and list value items.
  `parsed_value` replaces the `value` and `type` (`default_value` and `default_type` for parameter definitions)
  fields and accepts the value directly so manual conversion using `to_database()` is not needed anymore.
- Added a read-only field `entity_class_byname` to EntityClassItem (accessible from EntityItem as well)
  which works analogously to `entity_byname`.

## [0.32.2]

### Changed

- Alternative filter now filters entities, entity groups, metadata, alternatives and scenarios.
- Scenario filter now filters entity groups.

## [0.32.1]

### Removed

- The ``codename`` field and related stuff has been removed from ``DatabaseMapping``.

## [0.32.0]

Dropped support for Python 3.8.
Spine-Database-API now requires Python 3.9 or later, up to 3.12.

### Changed

- ``commit_session()`` now raises ``NothingToCommit`` when there is nothing to commit.
  Previously, it would raise ``SpineDBAPIException``.

## [0.31.6]

### Fixed

- Fixed a bug in scenario filter

## [0.31.5]

### Changed

- ``spine_io`` now uses ``gamsapi`` module instead of ``gdxcc``.
  GAMS version 42 or later is required for ``.gdx`` import/export functionality.

## [0.31.4]

### Fixed

- Fixed issues with removing committed items, then adding new items with the same unique key.

## [0.31.3]

### Added

- parameter_type table was added to the database. It defines valid value types for a parameter definition.
  The types are not currently enforced.
- display_mode and entity_class_display_mode tables were added to the database.
  They define available display modes and how each class should be displayed under each mode.
  This is for visualization purposes only.

### Changed

- DB server version was bumped from 7 to 8 due to the changes below.
- Scalar parameters (float, string, boolean) now have a proper type in `parameter_definition`, `parameter_value` and `list_value` tables.
  Previously, the type was left unspecified (`None`).
  Consequently, `to_database()` always returns a valid type string unless the value is `None`.
  **Breaking**: A type must now be always supplied to `from_database()` explicitly.
  A new migration script adds missing type information to existing databases.

## [0.31.2]

### Changed

- It is now possible to omit `name` for `add_entity_class_item()` if `dimension_name_list` is supplied instead.
  The name of the class is then automatically generated from the dimensions.
- It is now possible to omit `name` for `add_entity_item()` if `element_name_list` is supplied instead.
  The name of the entity is then automatically generated from the dimensions.

## [0.31.1]

### Changed

- The server default of `active_by_default` is now `True`.

### Removed

- `ScenarioActiveFlag` import and export mappings have been removed.
  While the flag column is still in the database schema, it is not used anywhere,
  nor is it accessible e.g. in Toolbox.

## [0.31.0]

This is the first release where we keep a Spine-Database-API specific changelog.

The database structure has changed quite a bit.
Large parts of the API have been rewritten or replaced by new systems.
We are still keeping many old entry points for backwards compatibility,
but those functions and methods are pending deprecation.

### Changed

- Python 3.12 is now supported.
- Objects and relationships have been replaced by *entities*.
  Zero-dimensional entities correspond to objects while multidimensional entities to relationships.

### Added

- *Entity alternatives* control the visibility of entities.
  This replaces previous tools, features and methods.
- Support for *superclasses*.
  It is now possible to set a superclass for an entity class.
  The class then inherits parameter definitions from its superclass.

### Removed

- Tools, features and methods have been removed.
