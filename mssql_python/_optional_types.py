# Copyright (c) Microsoft Corporation.
# Licensed under the MIT license.
"""Types available for parameter checks without importing optional value classes."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .json import Json
    from .vector import Vector

# An empty isinstance tuple matches nothing until the defining module is loaded.
json_type: "type[Json] | tuple[()]" = ()
vector_type: "type[Vector] | tuple[()]" = ()
