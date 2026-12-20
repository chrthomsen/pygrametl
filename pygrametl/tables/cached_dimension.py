"""This module contains the CachedDimension class."""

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

from .dimension import Dimension


class CachedDimension(Dimension):
    """A class for accessing a dimension. Does caching.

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
        lookupatts=(),
        idfinder=None,
        defaultidvalue=None,
        rowexpander=None,
        size=10000,
        prefill=False,
        cachefullrows=False,
        cacheoninsert=True,
        usefetchfirst=False,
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
        - size: the maximum number of rows to cache. If less than or equal
          to 0, unlimited caching is used. Default: 10000
        - prefill: a flag deciding if the cache should be filled when
          initialized. Default: False
        - cachefullrows: a flag deciding if full rows should be
          cached. If not, the cache only holds a mapping from
          lookupattributes to key values. Default: False
        - cacheoninsert: a flag deciding if the cache should be updated
          when insertions are done. Default: True
        - usefetchfirst: a flag deciding if the SQL:2008 FETCH FIRST
          clause is used when prefil is True. Depending on the used DBMS
          and DB driver, this can give significant savings wrt. to time and
          memory. Not all DBMSs support this clause yet. Default: False
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.
        """
        Dimension.__init__(
            self,
            name=name,
            key=key,
            attributes=attributes,
            lookupatts=lookupatts,
            idfinder=idfinder,
            defaultidvalue=defaultidvalue,
            rowexpander=rowexpander,
            targetconnection=targetconnection,
        )

        self.cacheoninsert = cacheoninsert
        self.__prefill = prefill
        self.__size = size
        if size > 0:
            if cachefullrows:
                self.__key2row = FIFODict(size)
            self.__vals2key = FIFODict(size)
        else:
            # Use dictionaries as unlimited caches
            if cachefullrows:
                self.__key2row = {}
            self.__vals2key = {}

        self.cachefullrows = cachefullrows

        if prefill:
            if cachefullrows:
                positions = tuple([self.all.index(att) for att in self.lookupatts])
                # select the key and all attributes
                sql = "SELECT %s FROM %s" % (
                    ", ".join(self.quotelist(self.all)),
                    name,
                )
            else:
                # select the key and the lookup attributes
                sql = "SELECT %s FROM %s" % (
                    ", ".join(self.quotelist([key] + list(self.lookupatts))),
                    name,
                )
                positions = range(1, len(self.lookupatts) + 1)
            if size > 0 and usefetchfirst:
                sql += " FETCH FIRST %d ROWS ONLY" % size

            self.targetconnection.execute(sql)

            if size <= 0:
                data = self.targetconnection.fetchalltuples()
            else:
                data = self.targetconnection.fetchmanytuples(size)

            for rawrow in data:
                if cachefullrows:
                    self.__key2row[rawrow[0]] = rawrow
                t = tuple([rawrow[i] for i in positions])
                self.__vals2key[t] = rawrow[0]

    def lookup(self, row, namemapping={}):
        if (
            self.__prefill
            and self.cacheoninsert
            and (self.__size <= 0 or len(self.__vals2key) < self.__size)
        ):
            # Everything is cached. We don't have to look in the DB
            res = self._before_lookup(row, namemapping)
            if res is not None:
                return res
            else:
                return self.defaultidvalue
        else:
            # Something is not cached so we have to use the classical lookup.
            # (We may still benefit from the cache due to a call of
            # _before_lookup)
            return Dimension.lookup(self, row, namemapping)

    def _before_lookup(self, row, namemapping):
        namesinrow = [(namemapping.get(a) or a) for a in self.lookupatts]
        searchtuple = tuple([row[n] for n in namesinrow])
        return self.__vals2key.get(searchtuple, None)

    def _after_lookup(self, row, namemapping, resultkey):
        if resultkey is not None and resultkey != self.defaultidvalue:
            namesinrow = [(namemapping.get(a) or a) for a in self.lookupatts]
            searchtuple = tuple([row[n] for n in namesinrow])
            self.__vals2key[searchtuple] = resultkey

    def _before_getbykey(self, keyvalue):
        if self.cachefullrows:
            res = self.__key2row.get(keyvalue)
            if res is not None:
                return dict(zip(self.all, res))
        return None

    def _after_getbykey(self, keyvalue, resultrow):
        if self.cachefullrows and resultrow[self.key] is not None:
            # if resultrow[self.key] is None, no result was found in the db
            self.__key2row[keyvalue] = tuple([resultrow[a] for a in self.all])

    def _before_update(self, row, namemapping):
        # We have to remove old values from the caches.
        key = namemapping.get(self.key) or self.key
        for att in self.lookupatts:
            if (att in namemapping and namemapping[att] in row) or att in row:
                # A lookup attribute is about to be changed and we should make
                # sure that the cache does not map from the old value.  Here,
                # we can only see the new value, but we can get the old lookup
                # values by means of the key:
                oldrow = self.getbykey(row[key])
                searchtuple = tuple([oldrow[n] for n in self.lookupatts])
                if searchtuple in self.__vals2key:
                    del self.__vals2key[searchtuple]
                break

        if self.cachefullrows and row[key] in self.__key2row:
            # The cached row is now incorrect. We must make sure it is
            # not in the cache.
            del self.__key2row[row[key]]

    def _after_update(self, row, namemapping):
        if (
            self.__prefill
            and self.cacheoninsert
            and (self.__size <= 0 or len(self.__vals2key) < self.__size)
        ):
            # Everything is cached and we sometimes avoid looking in the DB.
            # Therefore, we have to update the cache now. In _before_update,
            # we deleted the cached data.
            keyval = row[(namemapping.get(self.key) or self.key)]
            newrow = self.getbykey(keyval)  # This also updates __key2row
            self._after_lookup(newrow, {}, keyval)  # Updates __vals2key

    def _after_insert(self, row, namemapping, newkeyvalue):
        # After the insert, we can look the row up. Pretend that we
        # did that. Then we get the new data cached.
        # NB: Here we assume that the DB doesn't change or add anything.
        # For example, a DEFAULT value in the DB or automatic type coercion can
        # break this assumption.
        if self.cacheoninsert:
            self._after_lookup(row, namemapping, newkeyvalue)
            if self.cachefullrows:
                tmp = pygrametl.project(self.all, row, namemapping)
                tmp[self.key] = newkeyvalue
                self._after_getbykey(newkeyvalue, tmp)
