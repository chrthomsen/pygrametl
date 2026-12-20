"""This module contains the Dimension class."""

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

from . import helper


class Dimension(object):
    """A class for accessing a dimension. Does no caching."""

    def __init__(
        self,
        name,
        key,
        attributes,
        lookupatts=(),
        idfinder=None,
        defaultidvalue=None,
        rowexpander=None,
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
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.
        """
        if type(key) not in pygrametl._stringtypes:
            raise ValueError("Key argument must be a string")
        if not len(attributes):
            raise ValueError("No attributes given")

        if targetconnection is None:
            targetconnection = pygrametl.getdefaulttargetconnection()
            if targetconnection is None:
                raise ValueError("No target connection available")
        self.targetconnection = targetconnection
        self.name = name
        self.attributes = attributes
        self.key = key
        self.all = [
            key,
        ]
        self.all.extend(attributes)
        if lookupatts == ():
            lookupatts = attributes
        elif not len(lookupatts):
            raise ValueError("Lookupatts contain no attributes")
        elif not set(lookupatts) <= set(self.all):
            raise ValueError("Lookupatts is not a subset of attributes")

        self.lookupatts = lookupatts
        self.defaultidvalue = defaultidvalue
        self.rowexpander = rowexpander
        self.quote = helper._quote
        self.quotelist = lambda x: [self.quote(xn) for xn in x]
        pygrametl._alltables.append(self)

        # Now create the SQL that we will need...

        # This gives "SELECT key FROM name WHERE lookupval1 = %(lookupval1)s
        #             AND lookupval2 = %(lookupval2)s AND ..."
        self.keylookupsql = (
            "SELECT "
            + self.quote(key)
            + " FROM "
            + name
            + " WHERE "
            + " AND ".join(["%s = %%(%s)s" % (self.quote(lv), lv) for lv in lookupatts])
        )

        # This gives "SELECT key, att1, att2, ... FROM NAME WHERE key =
        # %(key)s"
        self.rowlookupsql = (
            "SELECT "
            + ", ".join(self.quotelist(self.all))
            + " FROM %s WHERE %s = %%(%s)s" % (name, self.quote(key), key)
        )

        # This gives "INSERT INTO name(key, att1, att2, ...)
        #             VALUES (%(key)s, %(att1)s, %(att2)s, ...)"
        self.insertsql = (
            "INSERT INTO "
            + name
            + "(%s" % (self.quote(key),)
            + (attributes and ", " or "")
            + ", ".join(self.quotelist(attributes))
            + ") VALUES ("
            + ", ".join(["%%(%s)s" % (att,) for att in self.all])
            + ")"
        )

        if idfinder is not None:
            self.idfinder = idfinder
        else:
            self.targetconnection.execute(
                "SELECT MAX(%s) FROM %s" % (self.quote(key), name)
            )
            self.__maxid = self.targetconnection.fetchonetuple()[0]
            if self.__maxid is None:
                self.__maxid = 0
            self.idfinder = self._getnextid

    def lookup(self, row, namemapping={}):
        """Find the key for the row with the given values.

        Arguments:

        - row: a dict which must contain at least the lookup attributes.
        - namemapping: an optional namemapping (see module's documentation).
        """
        key = self._before_lookup(row, namemapping)
        if key is not None:
            return key

        self.targetconnection.execute(self.keylookupsql, row, namemapping)

        keyvalue = self.targetconnection.fetchonetuple()[0]
        if keyvalue is None:
            keyvalue = self.defaultidvalue  # most likely also None...

        self._after_lookup(row, namemapping, keyvalue)
        return keyvalue

    def _before_lookup(self, row, namemapping):
        return None

    def _after_lookup(self, row, namemapping, resultkeyvalue):
        pass

    def getbykey(self, keyvalue):
        """Lookup and return the row with the given key value.

        If no row is found in the dimension table, the function returns
        a row where all values (including the key) are None.
        """
        if isinstance(keyvalue, dict):
            keyvalue = keyvalue[self.key]

        row = self._before_getbykey(keyvalue)
        if row is not None:
            return row
        self.targetconnection.execute(self.rowlookupsql, {self.key: keyvalue})
        row = self.targetconnection.fetchone(self.all)
        self._after_getbykey(keyvalue, row)
        return row

    def _before_getbykey(self, keyvalue):
        return None

    def _after_getbykey(self, keyvalue, resultrow):
        pass

    def getbyvals(self, values, namemapping={}):
        """Return a list of all rows with values identical to the given.

        Arguments:

        - values: a dict which must hold a subset of the tables attributes.
          All rows that have identical values for all attributes in this
          dict are returned.
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self._before_getbyvals(values, namemapping)
        if res is not None:
            return res

        # select all attributes from the table. The attributes available from
        # the values dict are used in the WHERE clause.
        attstouse = [a for a in self.attributes if a in values or a in namemapping]
        sql = (
            "SELECT "
            + ", ".join(self.quotelist(self.all))
            + " FROM "
            + self.name
            + " WHERE "
            + " AND ".join(
                ["%s = %%(%s)s" % (self.quote(att), att) for att in attstouse]
            )
        )

        self.targetconnection.execute(sql, values, namemapping)

        res = [r for r in self.targetconnection.rowfactory(self.all)]
        self._after_getbyvals(values, namemapping, res)
        return res

    def _before_getbyvals(self, values, namemapping):
        return None

    def _after_getbyvals(self, values, namemapping, resultrows):
        pass

    def update(self, row, namemapping={}):
        """Update a single row in the dimension table.

        Arguments:

        - row: a dict which must contain the key for the dimension.
          The row with this key value is updated such that it takes
          the value of row[att] for each attribute att which is also in
          row.
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self._before_update(row, namemapping)
        if res:
            return

        if self.key not in row:
            raise KeyError("The key value (%s) is missing in the row" % (self.key,))

        attstouse = [a for a in self.attributes if a in row or a in namemapping]
        if not attstouse:
            # Only the key was there - there are no attributes to update
            return

        sql = (
            "UPDATE "
            + self.name
            + " SET "
            + ", ".join(["%s = %%(%s)s" % (self.quote(att), att) for att in attstouse])
            + " WHERE %s = %%(%s)s" % (self.quote(self.key), self.key)
        )
        self.targetconnection.execute(sql, row, namemapping)
        self._after_update(row, namemapping)

    def _before_update(self, row, namemapping):
        return None

    def _after_update(self, row, namemapping):
        pass

    def ensure(self, row, namemapping={}):
        """Lookup the given row. If that fails, insert it. Return the key value.

        If the lookup fails and a rowexpander was set when creating the
        instance, this rowexpander is called before the insert takes place.

        Arguments:

        - row: the row to lookup or insert. Must contain the lookup
          attributes. Key is not required to be present but will be added
          using idfinder if missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self.lookup(row, namemapping)
        if res is not None and res != self.defaultidvalue:
            return res
        else:
            if self.rowexpander:
                row = self.rowexpander(row, namemapping)
                if not isinstance(row, dict):
                    raise TypeError(
                        "The rowexpander %s did not return a row"
                        % self.rowexpander.__qualname__
                    )
            return self.insert(row, namemapping)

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

        self.targetconnection.execute(self.insertsql, row, namemapping)
        self._after_insert(row, namemapping, keyval)
        return keyval

    def _before_insert(self, row, namemapping):
        return None

    def _after_insert(self, row, namemapping, newkeyvalue):
        pass

    def lookuprow(self, row, namemapping={}):
        """Perform a lookup followed by a getbykey.

        Given a row with the lookupatts, a row with all attributes
        is returned if it exists in the dimension table. Otherwise,
        a row where all values (including the key) are None is returned.

        Arguments:

        - row: A dict which must contain at least the lookupatts. All other
          items are ignored. The dict is not modified.
        - namemapping: an optional namemapping (see module's documentation).

        """
        res = self._before_lookuprow(row, namemapping)
        if res is not None:
            return res
        res = self.getbykey(self.lookup(row, namemapping))
        self._after_lookuprow(row, namemapping, res)
        return res

    def _before_lookuprow(self, row, namemapping):
        return None

    def _after_lookuprow(self, row, namemapping, resultrow):
        pass

    def _getnextid(self, ignoredrow, ignoredmapping):
        self.__maxid += 1
        return self.__maxid

    def endload(self):
        """Finalize the load."""
