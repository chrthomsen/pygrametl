"""A package for creating Extract-Transform-Load (ETL) programs in Python.

The package contains a number of classes for filling fact tables
and dimensions (including snowflaked and slowly changing dimensions),
classes for extracting data from different sources, classes for defining
'steps' in an ETL flow, and convenient functions for often-needed ETL
functionality.

The package's modules are:

- datasources for access to different data sources
- tables for giving easy and abstracted access to dimension and fact tables
- parallel for parallelizing ETL operations
- JDBCConnectionWrapper and jythonmultiprocessing for support of Jython
- aggregators for aggregating data
- steps for defining steps in an ETL flow
- FIFODict for providing a dict with a limited size and where elements are
  removed in first-in first-out order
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

# Imported so they can be patched through pygrametl.date and pygrametl.datetime
from datetime import date as date
from datetime import datetime as datetime
from sys import version_info

from .core.background_connection_wrapper import (
    BackgroundConnectionWrapper as BackgroundConnectionWrapper,
)
from .core.connection_wrapper import ConnectionWrapper
from .core.error import Error as Error
from .core.helper import (
    copy,
    datereader,
    datespan,
    datetimereader,
    endload,
    getbool,
    getdate,
    getdbfriendlystr,
    getdefaulttargetconnection,
    getfloat,
    getint,
    getstr,
    getstrippedstr,
    getstrornullvalue,
    gettimestamp,
    getvalue,
    getvalueor,
    keepasis,
    now,
    project,
    rename,
    renamefromto,
    renametofrom,
    rowfactory,
    setdefaults,
    today,
    tolower,
    toupper,
    ymdhmsparser,
    ymdparser,
)
from .core.helper import getsqlfriendlystr as getsqlfriendlystr
from .core.interface_error import InterfaceError as InterfaceError

if version_info[0] == 2:
    import types

    _stringtypes = types.StringTypes  # (str, unicode) on Python 2
else:  # For Python 3
    _stringtypes = (str,)


__version__ = "2.9"
__all__ = [
    "ConnectionWrapper",
    "_stringtypes",
    "copy",
    "datereader",
    "datespan",
    "datetimereader",
    "endload",
    "getbool",
    "getdate",
    "getdbfriendlystr",
    "getdefaulttargetconnection",
    "getfloat",
    "getint",
    "getstr",
    "getstrippedstr",
    "getstrornullvalue",
    "gettimestamp",
    "getvalue",
    "getvalueor",
    "keepasis",
    "now",
    "project",
    "rename",
    "renamefromto",
    "renametofrom",
    "rowfactory",
    "setdefaults",
    "today",
    "tolower",
    "toupper",
    "ymdhmsparser",
    "ymdparser",
]


_alltables = []


_today = None


_now = None


_defaulttargetconnection = None
