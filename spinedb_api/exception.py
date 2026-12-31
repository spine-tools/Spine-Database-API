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

"""
Spine DB API exceptions.
"""


class SpineDBAPIError(Exception):
    """Basic exception for errors raised by the API."""

    def __init__(self, msg: str | None = None):
        super().__init__(msg)
        self.msg = msg

    def __str__(self):
        return self.msg


class SpineIntegrityError(SpineDBAPIError):
    """Database integrity error while inserting/updating records.

    Attributes:
        msg (str): the message to be displayed
        id (int): the id the instance that caused a unique violation
    """

    def __init__(self, msg: str | None = None, id_=None):
        super().__init__(msg)
        self.id = id_


class SpineDBVersionError(SpineDBAPIError):
    """Database version error."""

    def __init__(self, url=None, current=None, expected=None, upgrade_available=True):
        super().__init__(msg=f"The database at '{url}' is not the expected version.")
        self.url = url
        self.current = current
        self.expected = expected
        self.upgrade_available = upgrade_available


class ParameterValueFormatError(SpineDBAPIError):
    """
    Failure in encoding/decoding a parameter value.

    Attributes:
        msg (str): an error message
    """

    def __init__(self, msg):
        super().__init__(msg)


class InvalidMapping(SpineDBAPIError):
    """
    Failure in import/export mapping.
    """

    def __init__(self, msg):
        super().__init__(msg)


class InvalidMappingComponent(InvalidMapping):
    def __init__(self, msg: str, rank: int | None = None):
        super().__init__(msg)
        self.rank = rank

    def __eq__(self, other):
        if not isinstance(other, InvalidMappingComponent):
            return NotImplemented
        return self.msg == other.msg and self.rank == other.rank


class ReaderError(SpineDBAPIError):
    """Failure in import reader."""


class NothingToCommit(SpineDBAPIError):
    """A notification that the session contains no changes."""

    def __init__(self):
        super().__init__("Nothing to commit.")


class NothingToRollback(SpineDBAPIError):
    """A notification that the session contains no changes."""

    def __init__(self):
        super().__init__("Nothing to rollback.")


class ItemExists(SpineDBAPIError):
    """A notification that a mapped item cannot be added since it already exists."""
