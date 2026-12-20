"""A package containing classes for making "steps" in an ETL flow."""

# Copyright (c) 2009-2020, Aalborg University (pygrametl@cs.aau.dk)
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

from .aggregated_row import AggregatedRow as AggregatedRow
from .aggregating_step import AggregatingStep as AggregatingStep
from .avg_aggregator import AvgAggregator as AvgAggregator
from .conditional_step import ConditionalStep
from .copy_step import CopyStep
from .dimension_step import DimensionStep
from .garbage_step import GarbageStep
from .helper import connectsteps
from .mapping_step import MappingStep
from .max_aggregator import MaxAggregator as MaxAggregator
from .min_aggregator import MinAggregator as MinAggregator
from .print_step import PrintStep
from .renaming_from_to_step import RenamingFromToStep, RenamingStep
from .renaming_to_from_step import RenamingToFromStep
from .scdimension_step import SCDimensionStep
from .source_step import SourceStep
from .step import Step
from .sum_aggregator import SumAggregator as SumAggregator
from .value_mapping_step import ValueMappingStep

__all__ = [
    "ConditionalStep",
    "CopyStep",
    "DimensionStep",
    "GarbageStep",
    "MappingStep",
    "PrintStep",
    "RenamingFromToStep",
    "RenamingStep",
    "RenamingToFromStep",
    "SCDimensionStep",
    "SourceStep",
    "Step",
    "ValueMappingStep",
    "connectsteps",
]
