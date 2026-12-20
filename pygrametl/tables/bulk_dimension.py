"""This module contains the BulkDimension class."""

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

import pygrametl

from .base_bulkloadable import _BaseBulkloadable
from .cached_dimension import CachedDimension


class BulkDimension(_BaseBulkloadable, CachedDimension):
    """A class for accessing a dimension table. Does caching and bulk loading.

    Unlike CachedBulkDimension, this class always caches all dimension data.

    The class caches all dimension members in memory. Newly inserted
    dimension members are also put into the cache. The class does not
    INSERT new dimension members into the underlying database table
    immediately when insert or ensure is invoked. Instead, the class does
    bulk loading of new members. When a certain amount of new dimension
    members have been inserted (configurable through __init__'s bulksize
    argument), a user-provided bulkloader method is called.

    Calls of lookup and ensure will only use the cache and does not invoke
    any database operations. It is also possible to use the update and
    getbyvals methods, but calls of these will invoke the bulkloader first
    (and performance can degrade). If the dimension table's full rows
    are cached (by setting __init__'s cachefullrow argument to True), a
    call of getbykey will only use the cache, but if cachefullrows==False
    (which is the default), the bulkloader is again invoked first.

    We assume that the DB doesn't change or add any attribute
    values that are cached.
    For example, a DEFAULT value in the DB or automatic type coercion can
    break this assumption.
    """

    def __init__(
        self,
        name,
        key,
        attributes,
        bulkloader,
        lookupatts=(),
        idfinder=None,
        defaultidvalue=None,
        rowexpander=None,
        cachefullrows=False,
        fieldsep="\t",
        rowsep="\n",
        nullsubst=None,
        tempdest=None,
        bulksize=500000,
        usefilename=False,
        strconverter=pygrametl.getdbfriendlystr,
        encoding=None,
        dependson=(),
        targetconnection=None,
    ):
        r"""Arguments:

        - name: the name of the dimension table in the DW.
        - key: the name of the primary key in the DW.
        - attributes: a sequence of the attribute names in the dimension
          table. Should not include the name of the primary key which is
          given in the key argument.
        - bulkloader: A method
          m(name, attributes, fieldsep, rowsep, nullsubst, tempdest) that
          is called to load data from a temporary file into the DW. The
          argument "attributes" is a list of the names of the columns to
          insert values into and show the order in which the attribute
          values appear in the temporary file.  The rest of the arguments
          are similar to those arguments with identical names that are
          described below. The argument "tempdest" can, however, be
          1) a string with a filename or 2) a file object. This is
          determined by the usefilename argument (see below).
        - lookupatts: A subset of the attributes that uniquely identify
          a dimension member. These attributes are thus used for looking
          up members. If not given, it is assumed that
          lookupatts = attributes.
        - idfinder: A function(row, namemapping) -> key value that assigns
          a value to the primary key attribute based on the content of the
          row and namemapping. If not given, it is assumed that the primary
          key is an integer, and the assigned key value is then the current
          maximum plus one.
        - defaultidvalue: An optional value to return when a lookup fails.
          This should thus be the ID for a preloaded "Unknown" member.
        - rowexpander: A function(row, namemapping) -> row. This function
          is called by ensure before insertion if a lookup of the row fails.
          This is practical if expensive calculations only have to be done
          for rows that are not already present. For example, for a date
          dimension where the full date is used for looking up rows, a
          rowexpander can be set such that week day, week number, season,
          year, etc. are only calculated for dates that are not already
          represented. If not given, no automatic expansion of rows is
          done.
        - cachefullrows: a flag deciding if full rows should be
          cached. If not, the cache only holds a mapping from
          lookupattributes to key values. Default: False
        - fieldsep: a string used to separate fields in the temporary
          file. Default: '\t'
        - rowsep: a string used to separate rows in the temporary file.
          Default: '\n'
        - nullsubst: an optional string used to replace None values.
          If nullsubst=None, no substitution takes place. Default: None
        - tempdest: a file object or None. If None a named temporary file
          is used. Default: None
        - bulksize: an int deciding the number of rows to load in one
          bulk operation. Default: 500000
        - usefilename: a value deciding if the file should be passed to the
          bulkloader by its name instead of as a file-like object. This is,
          e.g., necessary when the bulk loading is invoked through SQL
          (instead of directly via a method on the PEP249 driver). It is
          also necessary if the bulkloader runs in another process.
          Default: False
        - strconverter: a method m(value, nullsubst) -> str to convert
          values into strings that can be written to the temporary file and
          eventually bulkloaded. Default: pygrametl.getdbfriendlystr
        - encoding: a string with the encoding to use. If None,
          locale.getpreferredencoding() is used. This argument is
          ignored under Python 2! Default: None
        - dependson: a sequence of other bulkloadble tables that should
          be loaded before this instance does bulkloading. Default: ()
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.
        """
        _BaseBulkloadable.__init__(
            self,
            name=name,
            atts=[key] + [a for a in attributes],
            bulkloader=bulkloader,
            fieldsep=fieldsep,
            rowsep=rowsep,
            nullsubst=nullsubst,
            tempdest=tempdest,
            bulksize=bulksize,
            usefilename=usefilename,
            strconverter=strconverter,
            encoding=encoding,
            dependson=dependson,
        )

        CachedDimension.__init__(
            self,
            name=name,
            key=key,
            attributes=attributes,
            lookupatts=lookupatts,
            idfinder=idfinder,
            defaultidvalue=defaultidvalue,
            rowexpander=rowexpander,
            size=0,
            prefill=True,
            cachefullrows=cachefullrows,
            cacheoninsert=True,
            usefetchfirst=False,
            targetconnection=targetconnection,
        )

        self.emptyrow = dict(zip(self.atts, len(self.atts) * (None,)))

    def _before_getbyvals(self, values, namemapping):
        self._bulkloadnow()

    def _before_update(self, row, namemapping):
        self._bulkloadnow()

    def getbykey(self, keyvalue):
        """Lookup and return the row with the given key value.

        If no row is found in the dimension table, the function returns
        a row where all values (including the key) are None.
        """

        if not self.cachefullrows:
            self._bulkloadnow()
            return CachedDimension.getbykey(self, keyvalue)

        # else we do cache full rows and all rows are cached...
        if isinstance(keyvalue, dict):
            keyvalue = keyvalue[self.key]

        row = self._before_getbykey(keyvalue)
        if row is not None:
            return row
        else:
            # Do not look in the DB; we cache everything
            return self.emptyrow.copy()

    def insert(self, row, namemapping={}):
        """Insert the given row. Return the new key value.

        Arguments:

        - row: the row to insert. The dict is not updated. It must contain
          all attributes, and is allowed to contain more attributes than
          that. Key is not required to be present but will be added using
          idfinder if missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self._before_insert(row, namemapping)
        if res is not None:
            return res

        key = namemapping.get(self.key) or self.key
        if row.get(key) is None:
            keyval = self.idfinder(row, namemapping)
            row = dict(row)  # Make a copy to change
            row[key] = keyval
        else:
            keyval = row[key]

        _BaseBulkloadable.insert(self, row, namemapping)

        self._after_insert(row, namemapping, keyval)
        return keyval
