"""This module contains the TypeOneSlowlyChangingDimension class."""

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
from pygrametl.FIFODict import FIFODict

from .cached_dimension import CachedDimension


class TypeOneSlowlyChangingDimension(CachedDimension):
    """A class for accessing a slowly changing dimension of "type 1".

    Caching is used. We assume that the DB doesn't change or add any
    attribute values that are cached.
    For example, a DEFAULT value in the DB or automatic type coercion can
    break this assumption.
    """

    def __init__(
        self,
        name,
        key,
        attributes,
        lookupatts,
        type1atts=(),
        cachesize=10000,
        prefill=False,
        idfinder=None,
        usefetchfirst=False,
        cachefullrows=False,
        targetconnection=None,
    ):
        """Arguments:

        - name: the name of the dimension table in the DW.
        - key: the name of the primary key in the DW.
        - attributes: a sequence of the attribute names in the dimension
          table. Should not include the name of the primary key which is
          given in the key argument.
        - lookupatts: A subset of the attributes that uniquely identify
          a dimension member. These attributes are thus used for looking
          up members.
        - type1atts: A sequence of attributes that should have type1 updates
          applied, it cannot intersect with lookupatts. If not given, it is
          assumed that type1atts = attributes - lookupatts
        - cachesize: the maximum number of rows to cache. If less than or
          equal to 0, unlimited caching is used. Default: 10000
        - prefill: a flag deciding if the cache should be filled when
          initialized. Default: False
        - idfinder: A function(row, namemapping) -> key value that assigns
          a value to the primary key attribute based on the content of the
          row and namemapping. If not given, it is assumed that the primary
          key is an integer, and the assigned key value is then the current
          maximum plus one.
        - usefetchfirst: a flag deciding if the SQL:2008 FETCH FIRST
          clause is used when prefil is True. Depending on the used DBMS
          and DB driver, this can give significant savings wrt. to time and
          memory. Not all DBMSs support this clause yet. Default: False
        - cachefullrows: a flag deciding if full rows should be cached. If
          not, the cache only holds a mapping from lookupattributes to key
          values, and from key to the type 1 slowly changing attributes.
          Default: False
        - targetconnection: The ConnectionWrapper to use. If not given, the
          default target connection is used.
        """
        CachedDimension.__init__(
            self,
            name=name,
            key=key,
            attributes=attributes,
            lookupatts=lookupatts,
            idfinder=idfinder,
            defaultidvalue=None,
            rowexpander=None,
            size=cachesize,
            prefill=prefill,
            cachefullrows=cachefullrows,
            cacheoninsert=True,
            usefetchfirst=usefetchfirst,
            targetconnection=targetconnection,
        )

        if type1atts == ():
            type1atts = list(set(attributes) - set(lookupatts))
        elif not set(type1atts) < set(attributes):
            raise ValueError("Type1atts is not a subset of attributes")
        elif set(lookupatts) & set(type1atts):
            raise ValueError("Intersection between lookupatts and type1atts")

        # Ensures "lookupatts != attributes" as it prevents type 1 updates
        if not len(type1atts):
            raise ValueError("Type1atts contain no attributes")
        self.type1atts = type1atts

        # If entire rows are cached then we do not need a cache for type1atts
        if not cachefullrows:
            if cachesize > 0:
                self.__key2sca = FIFODict(cachesize)
            else:
                self.__key2sca = {}
            if prefill:
                sql = "SELECT %s FROM %s" % (
                    ", ".join(self.quotelist([key] + self.type1atts)),
                    name,
                )
                if cachesize > 0 and usefetchfirst:
                    sql += " FETCH FIRST %d ROWS ONLY" % cachesize
                self.targetconnection.execute(sql)

                if cachesize <= 0:
                    data = self.targetconnection.fetchalltuples()
                else:
                    data = self.targetconnection.fetchmanytuples(cachesize)

                for row in data:
                    self.__key2sca[row[0]] = row[1:]

    def scdensure(self, row, namemapping={}):
        """Lookup or insert a version of a slowly changing dimension member.

        .. Note:: Has side-effects on the given row.

        Arguments:

        - row: a dict containing the attributes for the table. It must
          contain all attributes if it is the first version of the row to be
          inserted, updates of existing rows need only contain lookupatts
          and a subset of type1atts as a missing type1atts is ignored and
          the existing value left as is in the database. Key is not required
          to be present but will be added using idfinder if missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        # NOTE: the "vals2key" cache is kept coherent by "scdensure", as it
        # only contains "lookupatts" which "scdensure" is prohibited from
        # changing

        keyval = self.lookup(row, namemapping)
        key = namemapping.get(self.key) or self.key
        if keyval is None:
            # The first version of the row is inserted
            keyval = self.insert(row, namemapping)
            row[key] = keyval
        else:
            # The row did exist so we update the type1atts provided
            row[key] = keyval

            # Checks if the new row contains any type1atts
            type1atts = set()
            for att in self.type1atts:
                if (namemapping.get(att) or att) in row:
                    type1atts.add(att)
            if not type1atts:
                return row[key]

            # Checks if any of the type1atts in the row are different
            if not self.cachefullrows and keyval in self.__key2sca:
                oldrow = dict(zip(self.type1atts, self.__key2sca[keyval]))
            else:
                oldrow = self.getbykey(keyval)

            tmptype1atts = set()
            for att in type1atts:
                rowatt = row[(namemapping.get(att) or att)]
                if oldrow[att] != rowatt:
                    tmptype1atts.add(att)
                    oldrow[att] = rowatt  # Saved for updating the cache
            type1atts = tmptype1atts
            if not type1atts:
                return row[key]

            # Updates only the type1atts that were changed in the row, the
            # update method is not used as lookupatts can never change
            updatesql = (
                "UPDATE "
                + self.name
                + " SET "
                + ", ".join(
                    ["%s = %%(%s)s" % (self.quote(att), att) for att in type1atts]
                )
                + " WHERE %s = %%(%s)s" % (self.quote(key), key)
            )

            self.targetconnection.execute(updatesql, row, namemapping)

            # Updates the caches that could be invalidated by scdensure
            if self.cachefullrows:
                self._after_getbykey(keyval, oldrow)
            else:
                self.__key2sca[keyval] = tuple(
                    [oldrow.get(att) for att in self.type1atts]
                )
        return row[key]

    def _after_getbykey(self, keyvalue, resultrow):
        if self.cachefullrows:
            CachedDimension._after_getbykey(self, keyvalue, resultrow)
        elif resultrow[self.key] is not None:
            self.__key2sca[keyvalue] = tuple([resultrow[a] for a in self.type1atts])

    def _after_update(self, row, namemapping):
        CachedDimension._after_update(self, row, namemapping)

        # Checks if changes were performed to the locally cached type1atts
        keyvalue = row[(namemapping.get(self.key) or self.key)]
        if self.cachefullrows or keyvalue not in self.__key2sca:
            return

        # A cached value could have been changed so the local cache is updated,
        # as the value is changed in place no rows are moved in the cache.
        oldtype1vals = dict(zip(self.type1atts, self.__key2sca[keyvalue]))
        self.__key2sca[keyvalue] = tuple(
            [row.get(namemapping.get(a, a)) or oldtype1vals[a] for a in self.type1atts]
        )

    def _after_insert(self, row, namemapping, newkeyvalue):
        CachedDimension._after_insert(self, row, namemapping, newkeyvalue)
        # NB: Here we assume that the DB doesn't change or add anything. For
        # example, a DEFAULT value in the DB or automatic type coercion can
        # break this assumption.
        if not self.cachefullrows:
            tmp = pygrametl.project(self.type1atts, row, namemapping)
            self.__key2sca[newkeyvalue] = tuple([tmp[a] for a in self.type1atts])
