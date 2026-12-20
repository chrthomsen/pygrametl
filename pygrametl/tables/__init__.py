"""This module contains classes for looking up rows, inserting rows
and updating rows in dimensions and fact tables. Rows are represented
as dictionaries mapping between attribute names and attribute values.

Note that named arguments should be used when instantiating classes. This
improves readability and guards against errors in case of future API changes.

Many of the methods take an optional 'namemapping' argument which is
explained here, but not repeated in the documentation for the individual
methods: Consider a method m which is given a row r and a namemapping n.
Assume that the method m uses the attribute a in r (i.e., r[a]). If the
attribute a is not in the namemapping, m will just use r[a] as expected.
But if the attribute a is in the namemapping, the name a is mapped to
another name and the other name is used. That means that m then uses
r[n[a]].  This is practical if attribute names in the considered rows and
DW tables differ. If, for example, data is inserted into an order dimension
in the DW that has the attribute order_date, but the source data uses the
attribte name date, we can use a name mapping from order_date to date:
dim.insert(row=..., namemapping={'order_date':'date'})
"""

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

from . import helper
from .accumulating_snapshot_fact_table import AccumulatingSnapshotFactTable
from .base_bulkloadable import _BaseBulkloadable as _BaseBulkloadable
from .base_partitioner import BasePartitioner
from .batch_fact_table import BatchFactTable
from .bulk_dimension import BulkDimension
from .bulk_fact_table import BulkFactTable
from .cached_bulk_dimension import CachedBulkDimension
from .cached_dimension import CachedDimension
from .decoupled import Decoupled as Decoupled
from .decoupled_dimension import DecoupledDimension
from .decoupled_fact_table import DecoupledFactTable
from .dimension import Dimension
from .dimension_partitioner import DimensionPartitioner
from .fact_table import FactTable
from .fact_table_partitioner import FactTablePartitioner
from .helper import definequote
from .slowly_changing_dimension import SCDimension as SCDimension
from .slowly_changing_dimension import SlowlyChangingDimension
from .snowflaked_dimension import SnowflakedDimension
from .subprocess_fact_table import SubprocessFactTable
from .type_one_slowly_changing_dimension import TypeOneSlowlyChangingDimension

__all__ = [
    "AccumulatingSnapshotFactTable",
    "BasePartitioner",
    "BatchFactTable",
    "BulkDimension",
    "BulkFactTable",
    "CachedBulkDimension",
    "CachedDimension",
    "DecoupledDimension",
    "DecoupledFactTable",
    "Dimension",
    "DimensionPartitioner",
    "FactTable",
    "FactTablePartitioner",
    "SlowlyChangingDimension",
    "SnowflakedDimension",
    "SubprocessFactTable",
    "TypeOneSlowlyChangingDimension",
    "definequote",
]


def _quote(x):
    return helper._quote(x)
