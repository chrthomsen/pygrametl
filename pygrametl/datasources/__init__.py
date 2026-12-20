"""A package holding classes that can be used as data sources."""

# Copyright (c) 2009-2023, Aalborg University (pygrametl@cs.aau.dk)
# All rights reserved.

# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:

# - Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.

# - Redistributions in binary form must reproduce the above copyright notice,
#   this list of conditions and the following disclaimer in the documentation
#   and/or other materials provided with the distribution.

# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

from csv import DictReader as CSVSource

from .cross_tabbing_source import CrossTabbingSource
from .dynamic_for_each_source import DynamicForEachSource
from .filtering_source import FilteringSource
from .hash_joining_source import HashJoiningSource
from .mapping_source import MappingSource
from .merge_joining_source import MergeJoiningSource
from .pandas_source import PandasSource
from .process_source import ProcessSource
from .round_robin_source import RoundRobinSource
from .sql_source import SQLSource
from .sql_transforming_source import SQLTransformingSource
from .transforming_source import TransformingSource
from .typed_csv_source import TypedCSVSource
from .union_source import UnionSource
from .unpivoting_source import UnpivotingSource

BackgroundSource = ProcessSource  # for compatibility
# The old thread-based BackgroundSource has been removed and
# replaced by ProcessSource
JoiningSource = HashJoiningSource  # for compatibility


__all__ = [
    "BackgroundSource",
    "CSVSource",
    "CrossTabbingSource",
    "DynamicForEachSource",
    "FilteringSource",
    "HashJoiningSource",
    "JoiningSource",
    "MappingSource",
    "MergeJoiningSource",
    "PandasSource",
    "ProcessSource",
    "RoundRobinSource",
    "SQLSource",
    "SQLTransformingSource",
    "TransformingSource",
    "TypedCSVSource",
    "UnionSource",
    "UnpivotingSource",
]
