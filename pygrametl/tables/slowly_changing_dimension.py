"""This module contains the SlowlyChangingDimension class."""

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

from operator import ge, gt, le, lt

import pygrametl
from pygrametl.FIFODict import FIFODict

from .dimension import Dimension


class SlowlyChangingDimension(Dimension):
    """A class for accessing a slowly changing dimension of "type 2".

    "Type 1" updates can also be applied for a subset of the attributes.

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
        orderingatt=None,
        versionatt=None,
        fromatt=None,
        fromfinder=None,
        toatt=None,
        tofinder=None,
        minfrom=None,
        maxto=None,
        srcdateatt=None,
        srcdateparser=pygrametl.ymdparser,
        type1atts=(),
        cachesize=10000,
        prefill=False,
        idfinder=None,
        usefetchfirst=False,
        useorderby=True,
        targetconnection=None,
    ):
        """Arguments:

        - name: the name of the dimension table in the DW.
        - key: the name of the primary key in the DW.
        - attributes: a sequence of the attribute names in the dimension
          table. Should not include the name of the primary key which is
          given in the key argument, but should include versionatt,
          fromatt, and toatt.
        - lookupatts: a sequence with a subset of the attributes that
          uniquely identify a dimension member. These attributes are thus
          used for looking up members.
        - orderingatt: the name of the attribute used to identify the
          newest version. The version holding the greatest value is
          considered to be the newest. If orderingatt is None, versionatt
          is used. If versionatt is also None, toatt is used and NULL is
          considered as the greatest value. If toatt is also None, fromatt
          is used and NULL is considered as the smallest values. If
          orderingatt, versionatt, toatt, and fromatt are all None, an
          error is raised.
        - versionatt: the name of the attribute holding the version number
        - fromatt: the name of the attribute telling from when the version
          becomes valid. Not used if None. Default: None
        - fromfinder: a function(targetconnection, row, namemapping)
          returning a value for the fromatt for a new version (the function
          is first used when it is determined that a new version must be
          added; it is not applied to determine this).
          If fromfinder is None and srcdateatt is also None,
          pygrametl.today is used as fromfinder. If fromfinder is None
          and srcdateatt is not None,
          pygrametl.datereader(srcdateatt, srcdateparser) is used.
          In other words, if no date attribute and no special
          date function are given, new versions get the date of the current
          day. If a date attribute is given (but no date function), the
          date attribute's value is converted (by means of srcdateparser)
          and a new version gets the result of this as the date it is valid
          from. Default: None
        - toatt: the name of the attribute telling until when the version
          is valid. Not used if None. Default: None
        - tofinder: a function(targetconnection, row, namemapping)
          returning a value for the toatt. If not set, fromfinder is used
          (note that if fromfinder is None, it is set to a default
          function -- see the comments about fromfinder. The possibly
          modified value is used here.) Default: None
        - minfrom: the value to use for fromatt for the 1st version of a
          member if fromatt is not already set. If None, the value is
          found in the same way as for other new versions, i.e., as
          described for fromfinder. If fromatt should take the value
          NULL for the 1st version, set minfrom to a tuple holding a single
          element which is None: (None,). Note that minto affects the 1st
          version, not any following versions. Note also that if the member
          to insert already contains a value for fromatt, minfrom is
          ignored.
          Default: None
        - maxto: the value to use for toatt for new members. Default: None
        - srcdateatt: the name of the attribute in the source data that
          holds a date showing when a version is valid from. The data is
          converted to a datetime by applying srcdateparser on it.
          If not None, the date attribute is also used when comparing
          a potential new version to the newest version in the DB.
          If None, the date fields are not compared. Default: None
        - srcdateparser: a function that takes one argument (a date in the
          format scrdateatt has) and returns a datetime.datetime.
          If srcdateatt is None, srcdateparser is not used.
          Default: pygrametl.ymdparser (i.e., the default value is a
          function that parses a string of the form 'yyyy-MM-dd')
        - type1atts: a sequence of attributes that should have type1 updates
          applied. Each attribute can be its name as a string meaning all
          versions of it will be updated or a tuple with the its name as a
          string and a boolean flag specifying if all version of it should be
          updated (True) or only the latest one (False). Default: ()
        - cachesize: the maximum size of the cache. 0 disables caching
          and values smaller than 0 allows unlimited caching.
        - prefill: decides if the cache should be prefilled with the newest
          versions. Default: False
        - idfinder: a function(row, namemapping) -> key value that assigns
          a value to the primary key attribute based on the content of the
          row and namemapping. If not given, it is assumed that the primary
          key is an integer, and the assigned key value is then the current
          maximum plus one.
        - usefetchfirst: a flag deciding if the SQL:2008 FETCH FIRST
          clause is used when prefil is True. Depending on the used DBMS
          and DB driver, this can give significant savings wrt. to time and
          memory. Not all DBMSs support this clause yet. Default: False
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.
        - useorderby: a flag deciding if ORDER BY is used in the SQL to
          select the newest version. If True, the DBMS thus does the
          sorting. If False, all versions are fetched and the highest
          version is found in Python. For some systems, this can lead to
          significant performance improvements. Default: True

        """
        # TODO: Should scdensure just override ensure instead of being a new
        #       method?

        Dimension.__init__(
            self,
            name=name,
            key=key,
            attributes=attributes,
            lookupatts=lookupatts,
            idfinder=idfinder,
            defaultidvalue=None,
            rowexpander=None,
            targetconnection=targetconnection,
        )

        if orderingatt is not None:
            self.orderingatt = orderingatt
        elif versionatt is not None:
            self.orderingatt = versionatt
        elif toatt is not None:
            self.orderingatt = toatt
        elif fromatt is not None:
            self.orderingatt = fromatt
        else:
            raise ValueError(
                "If orderingatt is None, either versionatt, "
                + "toatt, or fromatt must not be None"
            )

        self.versionatt = versionatt
        self.fromatt = fromatt
        if fromfinder is not None:
            self.fromfinder = fromfinder
        elif srcdateatt is not None:  # and fromfinder is None
            self.fromfinder = pygrametl.datereader(srcdateatt, srcdateparser)
        else:  # fromfinder is None and srcdateatt is None
            self.fromfinder = pygrametl.today
        self.toatt = toatt
        if tofinder is None:
            tofinder = self.fromfinder
        self.tofinder = tofinder
        self.minfrom = minfrom
        self.maxto = maxto
        self.srcdateatt = srcdateatt
        self.srcdateparser = srcdateparser
        self.type1atts = [att if type(att) is str else att[0] for att in type1atts]
        type1lookupatts = set(self.type1atts) & set(self.lookupatts)
        if type1lookupatts:
            raise ValueError(
                ", ".join(type1lookupatts)
                + " in both type1atts and lookupatts argument"
            )
        self.type1attsupdateall = dict(
            [(att, True) if type(att) is str else att for att in type1atts]
        )
        self.useorderby = useorderby
        if cachesize > 0:
            self.rowcache = FIFODict(cachesize)
            self.keycache = FIFODict(cachesize)
        elif cachesize < 0:
            self.rowcache = {}
            self.keycache = {}
        # else cachesize == 0 and we do not create any caches
        self.__cachesize = cachesize
        self.__prefill = cachesize and prefill  # no prefilling if no caching

        # Check that versionatt, fromatt and toatt are also declared as
        # attributes
        for var in [orderingatt, versionatt, fromatt, toatt] + self.type1atts:
            if var and var not in attributes:
                raise ValueError("%s not present in attributes argument" % (var,))

        # Now extend the SQL from Dimension such that we use the versioning
        self.keylookupsql += " ORDER BY %s DESC" % (self.quote(self.orderingatt),)
        # There could be NULLs in toatt and fromatt
        if self.orderingatt == self.toatt:
            self.keylookupsql += " NULLS FIRST"
        elif self.orderingatt == self.fromatt:
            self.keylookupsql += " NULLS LAST"

        # Now create SQL for looking up the key with a local sort
        # This gives "SELECT key, version FROM name WHERE
        # lookupval1 = %(lookupval1)s AND lookupval2 = %(lookupval2)s AND ..."
        self.keyversionlookupsql = (
            "SELECT "
            + self.quote(key)
            + ", "
            + self.quote(self.orderingatt)
            + " FROM "
            + name
            + " WHERE "
            + " AND ".join(["%s = %%(%s)s" % (self.quote(lv), lv) for lv in lookupatts])
        )

        if toatt:
            self.updatetodatesql = "UPDATE %s SET %s = %%(%s)s WHERE %s = %%(%s)s" % (
                name,
                self.quote(toatt),
                toatt,
                self.quote(key),
                key,
            )

        if self.toatt or self.fromatt:
            # Set up SQL and functions for lookupasof
            keyvalidityatts = [self.key]
            if self.toatt:
                keyvalidityatts.append(self.toatt)
            if self.fromatt:
                keyvalidityatts.append(self.fromatt)
            # This gives "SELECT key, {fromatt and/or toatt} FROM name
            #             WHERE lookupval1 = %(lookupval1) AND
            #             lookupval2 = %(lookupval2)s AND ..."
            #             ORDER BY orderingatt ASC NULLS {LAST or FIRST}"
            self.keyvaliditylookupsql = (
                "SELECT "
                + ", ".join(self.quotelist(keyvalidityatts))
                + " FROM "
                + name
                + " WHERE "
                + " AND ".join(
                    ["%s = %%(%s)s" % (self.quote(lv), lv) for lv in lookupatts]
                )
                + " ORDER BY %s ASC" % (self.quote(self.orderingatt),)
            )
            # There could be NULLs in toatt and fromatt. See the explanation for
            # the orderingatt argument above
            if self.orderingatt == self.toatt:
                self.keyvaliditylookupsql += " NULLS LAST"
            elif self.orderingatt == self.fromatt:
                self.keyvaliditylookupsql += " NULLS FIRST"

        if self.__prefill:
            self.__prefillcaches(usefetchfirst)

    def __prefillcaches(self, usefetchfirst):
        args = None
        if self.toatt:
            # We can use the toatt to see if rows are still current.
            # Select all attributes from the rows where maxto is set to the
            # default value (which may be NULL)
            sql = "SELECT %s FROM %s WHERE %s %s" % (
                ", ".join(self.quotelist(self.all)),
                self.name,
                self.quote(self.toatt),
                "IS NULL" if self.maxto is None else "= %(maxto)s",
            )
            if self.maxto is not None:
                args = {"maxto": self.maxto}
        else:
            # We have to find max(versionatt) for each group of lookupatts and
            # do a join to get the right rows.
            lookupattlist = ", ".join(self.quotelist(self.lookupatts))
            newestversions = "SELECT %s, MAX(%s) AS %s FROM %s GROUP BY %s" % (
                lookupattlist,
                self.quote(self.orderingatt),
                self.quote(self.orderingatt),
                self.name,
                lookupattlist,
            )
            joincond = " AND ".join(
                [
                    "A.%s = B.%s" % (self.quote(att), att)
                    for att in list(self.lookupatts) + [self.orderingatt]
                ]
            )
            sql = "SELECT %s FROM (%s) AS A, %s AS B WHERE %s" % (
                ", ".join(["B.%s AS %s" % (self.quote(att), att) for att in self.all]),
                newestversions,
                self.name,
                joincond,
            )

        # sql is a statement that fetches the newest versions from the database
        # in order to fill the caches, the FETCH FIRST clause is for a finite
        # cache, if the user set the flag that it is supported by the database.
        positions = [self.all.index(att) for att in self.lookupatts]
        if self.__cachesize > 0 and usefetchfirst:
            sql += " FETCH FIRST %d ROWS ONLY" % self.__cachesize
        self.targetconnection.execute(sql, args)

        if self.__cachesize < 0:
            allrawrows = self.targetconnection.fetchalltuples()
        else:
            allrawrows = self.targetconnection.fetchmanytuples(self.__cachesize)

        for rawrow in allrawrows:
            self.rowcache[rawrow[0]] = rawrow
            t = tuple([rawrow[i] for i in positions])
            self.keycache[t] = rawrow[0]

    def lookup(self, row, namemapping={}):
        """Find the key for the newest version with the given values.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - namemapping: an optional namemapping (see module's documentation).
        """
        if self.__prefill and (
            self.__cachesize < 0 or len(self.keycache) < self.__cachesize
        ):
            # Everything is cached. We don't have to look in the DB
            return self._before_lookup(row, namemapping)
        else:
            # Something is not cached so we have to use the classical lookup.
            # Note that __init__ updated self.keylookupsql to use ORDER BY ...
            if self.useorderby:
                return Dimension.lookup(self, row, namemapping)
            else:
                return self.__lookupnewestlocally(row, namemapping)

    def __lookupnewestlocally(self, row, namemapping):
        """Find the key for the newest version of the row with the given values.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - namemapping: an optional namemapping (see module's documentation).
        """
        # Based on Dimension.lookup, but uses keyversionlookupsql and
        # finds the newest version locally (no sorting on the DBMS)
        key = self._before_lookup(row, namemapping)
        if key is not None:
            return key

        self.targetconnection.execute(self.keyversionlookupsql, row, namemapping)

        versions = [kv for kv in self.targetconnection.fetchalltuples()]
        if not versions:
            # There is no existing version
            keyvalue = None
        else:
            # Look in all (key, version) pairs and find the key for the newest
            # version
            keyvalue, versionvalue = versions[-1]
            for kv in versions:
                if kv[1] > versionvalue:
                    keyvalue, versionvalue = kv

        self._after_lookup(row, namemapping, keyvalue)
        return keyvalue

    def scdensure(self, row, namemapping={}):
        """Lookup or insert a version of a slowly changing dimension member.

        .. Note:: Has side-effects on the given row.

        Arguments:

        - row: a dict containing the attributes for the member.
          key, versionatt, fromatt, and toatt are not required to be
          present but will be added (if defined).
        - namemapping: an optional namemapping (see module's documentation).
        """
        key = namemapping.get(self.key) or self.key
        if self.versionatt:
            versionatt = namemapping.get(self.versionatt) or self.versionatt
        else:
            versionatt = None
        if self.fromatt:  # this protects us against None in namemapping.
            fromatt = namemapping.get(self.fromatt) or self.fromatt
        else:
            fromatt = None
        if self.toatt:
            toatt = namemapping.get(self.toatt) or self.toatt
        else:
            toatt = None
        if self.srcdateatt:
            srcdateatt = namemapping.get(self.srcdateatt) or self.srcdateatt
        else:
            srcdateatt = None

        # Get the newest version and compare to that
        keyval = self.lookup(row, namemapping)
        if keyval is None:
            # It is a new member. We add the first version.
            if versionatt:
                row[versionatt] = 1

            if fromatt and fromatt not in row:
                if self.minfrom is not None:
                    # We need the following hack to distinguish between
                    # 'not set' and 'use the value None'...
                    if self.minfrom == (None,):
                        row[fromatt] = None
                    else:
                        row[fromatt] = self.minfrom
                else:
                    row[fromatt] = self.fromfinder(
                        self.targetconnection, row, namemapping
                    )
            if toatt and toatt not in row:
                row[toatt] = self.maxto
            row[key] = self.insert(row, namemapping)
            return row[key]
        else:
            # There is an existing version. Check if the attributes are
            # identical
            type1updates = {}  # for type 1
            addnewversion = False  # for type 2
            other = self.getbykey(keyval)  # the full existing version
            for att in self.all:
                # Special (non-)handling of versioning and key attributes:
                if att in (self.key, self.orderingatt, self.versionatt):
                    # Don't compare these - we don't expect them to have
                    # meaningful values in row
                    continue
                # We may have to compare the "from" and "to" dates
                elif att == self.toatt:
                    if other[self.toatt] != self.maxto:
                        # That version was closed manually or by closecurrent
                        # and we now have to add a new version
                        addnewversion = True
                elif att == self.fromatt:
                    if self.srcdateatt is None:  # We don't compare dates then
                        continue
                    else:
                        # We have to compare the dates in row[..] and other[..]
                        # We have to make sure that the dates are of comparable
                        # types.
                        rdt = self.srcdateparser(row[srcdateatt])
                        if rdt == other[self.fromatt]:
                            continue  # no change in the "from attribute"
                        elif isinstance(rdt, type(other[self.fromatt])):
                            # they are not equal but are of the same type, so
                            # we are dealing with a new date
                            addnewversion = True
                        else:
                            # They have different types (and are thus not
                            # equal). Try to convert to strings and see if they
                            # are equal.
                            modref = self.targetconnection.getunderlyingmodule()
                            rowdate = modref.Date(rdt.year, rdt.month, rdt.day)
                            if str(rowdate).strip("'\"") != str(
                                other[self.fromatt]
                            ).strip("'\""):
                                addnewversion = True
                # Handling of "normal" attributes:
                else:
                    mapped = namemapping.get(att) or att
                    if row[mapped] != other[att]:
                        if att in self.type1atts:
                            type1updates[att] = row[mapped]
                        else:
                            addnewversion = True
                if addnewversion and not self.type1atts:
                    # We don't have to look for possible type 1 updates
                    # and we already know that a type 2 update is needed.
                    break
                # else: continue

            if len(type1updates) > 0:
                # Some type 1 updates were found
                self.__preparetype1updates(type1updates, other, addnewversion)

            if addnewversion:  # type 2
                # Make a new row version and insert it
                row.pop(key, None)
                if versionatt:
                    row[versionatt] = other[self.versionatt] + 1

                if fromatt:
                    row[fromatt] = self.fromfinder(
                        self.targetconnection, row, namemapping
                    )
                if toatt:
                    row[toatt] = self.maxto
                row[key] = self.insert(row, namemapping)
                # Update the todate attribute in the old row version in the DB
                # if it has not been set manually or by closecurrent
                if toatt and other[self.toatt] == self.maxto:
                    toattval = self.tofinder(self.targetconnection, row, namemapping)
                    self.targetconnection.execute(
                        self.updatetodatesql,
                        {self.key: keyval, self.toatt: toattval},
                    )
                # Only cache the newest version
                if self.__cachesize and keyval in self.rowcache:
                    del self.rowcache[keyval]
            else:
                # Update the row dict by giving version and dates and the key
                row[key] = keyval
                if self.versionatt:
                    row[versionatt] = other[self.versionatt]
                if self.fromatt:
                    row[fromatt] = other[self.fromatt]
                if self.toatt:
                    row[toatt] = other[self.toatt]

            return row[key]

    def _before_lookup(self, row, namemapping):
        if self.__cachesize:
            namesinrow = [(namemapping.get(a) or a) for a in self.lookupatts]
            searchtuple = tuple([row[n] for n in namesinrow])
            return self.keycache.get(searchtuple, None)
        return None

    def _after_lookup(self, row, namemapping, resultkey):
        if self.__cachesize and resultkey is not None:
            namesinrow = [(namemapping.get(a) or a) for a in self.lookupatts]
            searchtuple = tuple([row[n] for n in namesinrow])
            self.keycache[searchtuple] = resultkey

    def _before_getbykey(self, keyvalue):
        if self.__cachesize:
            res = self.rowcache.get(keyvalue)
            if res is not None:
                return dict(zip(self.all, res))
        return None

    def _after_getbykey(self, keyvalue, resultrow):
        if self.__cachesize and resultrow[self.key] is not None:
            # if resultrow[self.key] is None, no result was found in the db
            self.rowcache[keyvalue] = tuple([resultrow[a] for a in self.all])

    def _before_update(self, row, namemapping):
        # We have to remove old values from the caches if they exist.
        if self.__cachesize == 0:
            return

        key = namemapping.get(self.key) or self.key
        for att in self.lookupatts:
            if (att in namemapping and namemapping[att] in row) or att in row:
                # A lookup attribute is about to be changed and we should make
                # sure that the cache does not map from the old value.  Here,
                # we can only see the new value, but we can get the old lookup
                # values by means of the key:
                oldrow = self.getbykey(row[key])
                searchtuple = tuple([oldrow[n] for n in self.lookupatts])
                if searchtuple in self.keycache:
                    del self.keycache[searchtuple]
                break

        if row[key] in self.rowcache:
            # The cached row is now incorrect. We must make sure it is
            # not in the cache.
            del self.rowcache[row[key]]

        return

    def _after_insert(self, row, namemapping, newkeyvalue):
        # After the insert, we can look it up. Pretend that we
        # did that. Then we get the new data cached.
        # NB: Here we assume that the DB doesn't change or add anything.
        # For example, a DEFAULT value in the DB or automatic type coercion can
        # break this assumption.
        # Note that we always cache inserted members (in CachedDimension
        # this is an option).
        if self.__cachesize:
            self._after_lookup(row, namemapping, newkeyvalue)
            tmp = pygrametl.project(self.all[1:], row, namemapping)
            tmp[self.key] = newkeyvalue
            self._after_getbykey(newkeyvalue, tmp)

    def __preparetype1updates(self, updates, lookupvalues, type2changes):
        # Perform type 1 updates for the latest version unless type2changes is
        # True as the latest version then is a new version about to be inserted
        updateslatest = {
            att: value
            for (att, value) in updates.items()
            if not self.type1attsupdateall[att]
        }
        if updateslatest and not type2changes:
            self.__performtype1updates([lookupvalues[self.key]], updateslatest)

        # Perform type 1 updates for all version
        updatesall = {
            att: value
            for (att, value) in updates.items()
            if self.type1attsupdateall[att]
        }
        if updatesall:
            self.targetconnection.execute(self.keylookupsql, lookupvalues)
            updatekeys = [e[0] for e in self.targetconnection.fetchalltuples()]
            updatekeys.reverse()
            self.__performtype1updates(updatekeys, updatesall)

    def __performtype1updates(self, updatekeys, updates):
        # Generate SQL for the update
        valparts = ", ".join(["%s = %%(%s)s" % (self.quote(k), k) for k in updates])
        keyparts = ", ".join([str(k) for k in updatekeys])
        sql = "UPDATE %s SET %s WHERE %s IN (%s)" % (
            self.name,
            valparts,
            self.quote(self.key),
            keyparts,
        )

        # Execute SQL to perform the update
        self.targetconnection.execute(sql, updates)

        # Remove from our own cache
        if self.__cachesize:
            for key in updatekeys:
                if key in self.rowcache:
                    del self.rowcache[key]

    def closecurrent(self, row, namemapping={}, end=pygrametl.today()):
        """Close the current version by setting its toatt if it is maxto.

        The newest version will have its toatt set to the given end
        argument (default pygrametl.today(), i.e., the current date) only
        if the value for the newest row's toatt currently is maxto.
        Otherwise no update will be done.
        If toatt is not defined an exception is raised.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - namemapping: an optional namemapping (see module's documentation)
        - end: the value to set for the newest version. Default: The current
          date as given by pygrametl.today()
        """
        if self.toatt is None:
            raise RuntimeError("A toatt must be defined")
        keyval = self.lookup(row, namemapping)
        if keyval is None:
            raise RuntimeError("Member does not exist and cannot be closed")
        existing = self.getbykey(keyval)
        if existing[self.toatt] == self.maxto:
            self.update({self.key: keyval, self.toatt: end})

    def lookuprowasof(self, row, when, inclusive, namemapping={}):
        """Find the entire row version that was valid at a given time.

        If both fromatt and toatt have been set, the method returns the row
        version where the given time is between them. If only toatt
        has been defined, the method returns the first row version
        where toatt is after the given time. If only fromatt is defined,
        the method returns the most recent row version where fromatt
        is before the given time. See also the description of the argument
        inclusive. For this to be possible, fromatt and/or toatt must have
        been set. If this is not the case, a RuntimeError is raised. If no
        valid version is found for the given time, a row where each
        attribute is None is returned

        Note that this function cannot exploit the cache and always results
        in the execution of a SQL query.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - when: the time when the version should be valid. This argument
          must be of a type that can be compared (using <, <=, ==, =>, >)
          to values in fromatt and/or toatt.
        - inclusive: decides if the values of fromatt and/or toatt are
          allowed to be equal to the value of when in the version to find.
          If only one of fromatt and toatt has been set, the argument
          should be a single Boolean. If both fromatt and toatt have been
          set, the argument should be a tuple of two Booleans where the
          first element decides if the fromatt value can be equal to the
          the value of when and the second element decides the same for
          toatt. This tuple must not be (False, False).
        - namemapping: an optional namemapping (see module's documentation).

        """
        key = self.lookupasof(row, when, inclusive, namemapping)
        if key is None:
            # No need to try to find this row in the DB
            return {a: None for a in self.all}
        else:
            return self.getbykey(key)

    def lookupasof(self, row, when, inclusive, namemapping={}):
        """Find the key of the version that was valid at a given time.

        If both fromatt and toatt have been set, the method returns the key
        of the version where the given time is between them. If only toatt
        has been defined, the method returns the key of the first version
        where toatt is after the given time. If only fromatt is defined,
        the method returns the key of the most recent version where fromatt
        is before the given time. See also the description of the argument
        inclusive. For this to be possible, fromatt and/or toatt must have
        been set. If this is not the case, a RuntimeError is raised. If no
        valid version is found for the given time, None is returned.

        Note that this function cannot exploit the cache and always results
        in the execution of a SQL query.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - when: the time when the version should be valid. This argument
          must be of a type that can be compared (using <, <=, ==, =>, >)
          to values in fromatt and/or toatt.
        - inclusive: decides if the values of fromatt and/or toatt are
          allowed to be equal to the value of when in the version to find.
          If only one of fromatt and toatt has been set, the argument
          should be a single Boolean. If both fromatt and toatt have been
          set, the argument should be a tuple of two Booleans where the
          first element decides if the fromatt value can be equal to the
          the value of when and the second element decides the same for
          toatt. This tuple must not be (False, False).
        - namemapping: an optional namemapping (see module's documentation).

        """
        if self.fromatt and self.toatt:
            return self._lookupasofusingfromattandtoatt(
                row, when, inclusive, namemapping
            )
        elif self.fromatt:
            return self._lookupasofusingfromatt(row, when, inclusive, namemapping)
        elif self.toatt:
            return self._lookupasofusingtoatt(row, when, inclusive, namemapping)
        else:
            raise RuntimeError(
                "fromatt and/or toatt must be set if lookupasof should be used"
            )

    def _getversions(self, row, namemapping):
        """Return an ordered list of all versions of a given member"""
        # The constructed SQL depends on what arguments the user
        # passed to __init__.
        self.targetconnection.execute(self.keyvaliditylookupsql, row, namemapping)
        return [kv for kv in self.targetconnection.rowfactory()]

    def _lookupasofusingtoatt(self, row, when, inclusive, namemapping):
        """Helper function for lookupasof"""
        # _getversions gives back all versions [1st, 2nd, ...] sorted on
        # fromatt and with NULLS LAST in this case (see how
        # self.keyvaliditylookupsql is made in __init__).  We iterate over the
        # list and when we find a version where toatt > when (or >= if
        # inclusive is True), it is the version that was valid at "when",
        # i.e., the one we are looking for. If toatt is None, we're looking at
        # the last version and, since it doesn't have an explicit timestamp,
        # we must assume that it was/will be valid at time "when".
        op = ge if inclusive else gt
        versions = self._getversions(row, namemapping)
        for ver in versions:
            toattval = ver[self.toatt]
            if toattval is None or op(toattval, when):
                return ver[self.key]
        return None

    def _lookupasofusingfromatt(self, row, when, inclusive, namemapping):
        """Helper function for lookupasof"""
        # _getversions gives back all versions [1st, 2nd, ...] sorted on
        # fromatt and with NULLS FIRST in this case (see how
        # self.keyvaliditylookupsql is made in __init__).  We revert the list
        # and iterate over it. When we find a version where fromatt < when (or
        # <= if inclusive is True), it is the most recent version that became
        # valid before "when", i.e., the one we are looking for. If fromatt is
        # None, we're looking at the 1st version and, since it doesn't have an
        # explicit timestamp, we must assume that it was valid at time "when".
        op = le if inclusive else lt
        versions = self._getversions(row, namemapping)
        versions.reverse()
        for ver in versions:
            fromattval = ver[self.fromatt]
            if fromattval is None or op(fromattval, when):
                return ver[self.key]
        return None

    def _lookupasofusingfromattandtoatt(self, row, when, inclusive, namemapping):
        """Helper function for lookupasof"""
        # At least one of the timestamps must be included as there otherwise
        # would be gaps between versions. In other words, [from, to), (from,
        # to], and [from, to] are possible, but (from, to) is not
        if not any(inclusive):
            raise ValueError(
                "At least one of inclusive[0] and inclusive[1] must be True"
            )
        # We do as in _lookupasofusingtoatt, but also have to check that the
        # version had become valid (i.e., fromatt < when (or <=))
        fromop = le if inclusive[0] else lt
        toop = ge if inclusive[1] else gt
        versions = self._getversions(row, namemapping)

        for ver in versions:
            toattval = ver[self.toatt]
            if toattval is None or toop(toattval, when):
                fromattval = ver[self.fromatt]
                if fromattval is None or fromop(fromattval, when):
                    return ver[self.key]
                else:
                    # Different versions don't overlap in the dimension, so no
                    # need to look further
                    break
        return None


SCDimension = SlowlyChangingDimension
