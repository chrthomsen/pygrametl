"""This module contains the SnowflakedDimension class."""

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

from .dimension import Dimension

# NB: SnowflakedDimension's methods may have side-effects:
# row[somedim.key] = someval.


class SnowflakedDimension(object):
    """A class for accessing a snowflaked dimension spanning several tables
    in the underlying database. Lookups and inserts are then automatically
    spread out over the relevant tables while the programmer only needs
    to interact with a single SnowflakedDimension instance.
    """

    def __init__(self, references, expectboguskeyvalues=False):
        """Arguments:

        - references: a sequence of pairs of Dimension objects
          [(a1,a2), (b1,b2), ...] meaning that a1 has a foreign key to a2
          etc. a2 may itself be a sequence of Dimensions:
          [(a1, [a21, a22, ...]), (b1, [b21, b22, ...]), ...].

          The first element of the first pair (a1 in the example above) must
          be the dimension table representing the lowest level in the
          hierarchy (i.e., the dimension table the closest to the fact
          table).

          Each dimension must be reachable in a unique way (i.e., the
          given dimensions form a tree).

          A foreign key must have the same name as the primary key it
          references.

        - expectboguskeyvalues: If expectboguskeyvalues is True, we allow a
          key that is used as lookup attribute in a lower level to hold a
          wrong value (which would typically be None). When ensure or
          insert is called, we find the correct value for the key in the
          higher level.  If expectboguskeyvalues, we again try a lookup on
          the lower level after this. If expectboguskeyvalues is False, we
          move directly on to do an insert. Default: False
        """
        self.root = references[0][0]
        self.targetconnection = self.root.targetconnection
        self.key = self.root.key
        self.lookupatts = self.root.lookupatts

        dims = {self.root}
        self.refs = {}
        self.refkeys = {}
        self.all = self.root.all[:]
        for dim, refeddims in references:
            # Check that all dimensions use the same target connection.
            # Build the dict self.refs:
            #           {dimension -> set(refed dimensions)}
            # Build self.all from dimensions' lists
            # Keep track of seen dimensions by means of the set dims and
            # ensure that each table is only reachable once.
            if isinstance(refeddims, Dimension):
                # If there is only one dimension, then make a tuple with that
                refeddims = (refeddims,)
            for rd in refeddims:
                if rd.targetconnection is not self.targetconnection:
                    raise ValueError("Different connections used")
                if rd in dims:
                    raise ValueError("The tables do not form a tree")
                dims.add(rd)
                tmp = self.refs.get(dim, set())
                tmp.add(rd)
                self.refs[dim] = tmp
                # The key is alredy there as we assume FKs and PKs have
                # identical names
                self.all.extend(list(rd.attributes))

        # Check that all dimensions in dims are reachable from the root
        dimscopy = dims.copy()
        dimscopy.remove(self.root)
        for targets in self.refs.values():
            for target in targets:
                # It is safe to use remove as each dim is only referenced once
                dimscopy.remove(target)
        # Those dimensions that are left in dims at this point are unreachable
        if len(dimscopy) != 0:
            raise ValueError("Not every given dimension is reachable")

        # Construct SQL...

        self.keylookupsql = self.root.keylookupsql

        self.allnames = [self.root.key]
        for dim in dims:
            for att in dim.attributes:
                self.allnames.append(att)

        # Make sure that there are no duplicated names:
        if len(self.allnames) != len(set(self.allnames)):
            raise ValueError("Duplicated attribute names found")

        self.alljoinssql = (
            "SELECT "
            + ", ".join(self.root.quotelist(self.allnames))
            + " FROM "
            + " NATURAL JOIN ".join(d.name for d in dims)
        )
        self.rowlookupsql = self.alljoinssql + " WHERE %s.%s = %%(%s)s" % (
            self.root.name,
            self.root.quote(self.root.key),
            self.root.key,
        )

        self.levels = {}
        self.__buildlevels(self.root, 0)
        self.levellist = list(range(len(self.levels)))
        self.levellist.reverse()

        self.expectboguskeyvalues = expectboguskeyvalues

    def __buildlevels(self, node, level):
        tmp = self.levels.get(level, [])
        tmp.append(node)
        self.levels[level] = tmp
        for ref in self.refs.get(node, []):
            self.__buildlevels(ref, level + 1)

    def lookup(self, row, namemapping={}):
        """Find the key for the row with the given values.

        Arguments:

        - row: a dict which must contain at least the lookup attributes
          which all must come from the root (the table closest to the
          fact table).
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self._before_lookup(row, namemapping)
        if res:
            return res
        res = self.root.lookup(row, namemapping)
        self._after_lookup(row, namemapping, res)
        return res

    def _before_lookup(self, row, namemapping):
        return None

    def _after_lookup(self, row, namemapping, resultkeyvalue):
        pass

    def getbykey(self, keyvalue, fullrow=False):
        """Lookup and return the row with the given key value.

        If no row is found in the dimension table, the function returns
        a row where all values (including the key) are None.

        Arguments:

        - keyvalue: the key value of the row to lookup.
        - fullrow: a flag deciding if the full row (with data from
          all tables in the snowflake) should be returned. If False,
          only data from the lowest level in the hierarchy (i.e., the table
          the closest to the fact table) is returned. Default: False
        """
        res = self._before_getbykey(keyvalue, fullrow)
        if res:
            return res
        if not fullrow:
            res = self.root.getbykey(keyvalue)
        else:
            self.targetconnection.execute(self.rowlookupsql, {self.root.key: keyvalue})
            res = self.targetconnection.fetchone(self.allnames)
        self._after_getbykey(keyvalue, res, fullrow)
        return res

    def _before_getbykey(self, keyvalue, fullrow=False):
        return None

    def _after_getbykey(self, keyvalue, resultrow, fullrow=False):
        pass

    def getbyvals(self, values, namemapping={}, fullrow=False):
        """Return a list of all rows with values identical to the given.

        Arguments:

        - values: a dict which must hold a subset of the tables attributes.
          All rows that have identical values for all attributes in this
          dict are returned.
        - namemapping: an optional namemapping (see module's documentation).
        - fullrow: a flag deciding if the full row (with data from
          all tables in the snowflake) should be returned. If False,
          only data from the lowest level in the hierarchy (i.e., the table
          the closest to the fact table) is returned. Default: False
        """
        res = self._before_getbyvals(values, namemapping)
        if res is not None:
            return res

        if not fullrow:
            res = self.root.getbyvals(values, namemapping)
        else:
            # select all attributes from the table.
            # The attributes available from the
            # values dict are used in the WHERE clause.
            attstouse = [a for a in self.allnames if a in values or a in namemapping]
            sqlwhere = " WHERE " + " AND ".join(
                ["%s = %%(%s)s" % (self.root.quote(att), att) for att in attstouse]
            )
            self.targetconnection.execute(
                self.alljoinssql + sqlwhere, values, namemapping
            )
            res = [r for r in self.targetconnection.rowfactory(self.allnames)]

        self._after_getbyvals(values, namemapping, res)
        return res

    def _before_getbyvals(self, values, namemapping, fullrow=False):
        return None

    def _after_getbyvals(self, values, namemapping, resultrows, fullrow=False):
        pass

    def update(self, row, namemapping={}):
        """Update rows in the participating dimension tables.

        If the key of a participating dimension D is in the given row,
        D.update(...) is invoked.

        Note that this function is not good to use for updating a foreign
        key which here has the same name as the referenced primary key: The
        referenced table could then also get updated unless it is ensured
        that none of its attributes are present in the given row.

        In other words, it is often better to use the update function
        directly on the Dimensions that should be updated.

        Arguments:

        - row: a dict. If the key of a participating dimension D is in the
          dict, D.update(...) is invoked.
        - namemapping: an optional namemapping (see module's documentation).
        """
        res = self._before_update(row, namemapping)
        if res is not None:
            return

        for level in self.levellist:
            for dim in self.levels[level]:
                if dim.key in row or (
                    dim.key in namemapping and namemapping[dim.key] in row
                ):
                    dim.update(row, namemapping)

        self._after_update(row, namemapping)

    def _before_update(self, row, namemapping):
        return None

    def _after_update(self, row, namemapping):
        pass

    def ensure(self, row, namemapping={}):
        """Lookup the given member. If that fails, insert it. Return key value.

        If the member must be inserted, data is automatically inserted in
        all participating tables where (part of) the member is not
        already represented.

        Key values for different levels may be added to the row. It is
        NOT guaranteed that key values for all levels exist in row
        afterwards.

        Arguments:

        - row: the row to lookup or insert. Must contain the lookup
          attributes. Key is not required to be present but will be added
          using idfinder if missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        (key, _) = self.__ensure_helper(self.root, row, namemapping, False)
        return key

    def insert(self, row, namemapping={}):
        """Insert the given member. If that fails, insert it. Return key value.

        Data is automatically inserted in all participating tables where
        (part of) the member is not already represented. If nothing is
        inserted at all, a ValueError is raised.

        Key values for different levels may be added to the row. It is
        NOT guaranteed that key values for all levels exist in row
        afterwards.

        Arguments:

        - row: the row to lookup or insert. Must contain the lookup
          attributes. Key is not required to be present but will be added
          using idfinder if missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        key = self._before_insert(row, namemapping)
        if key is not None:
            return key
        (key, insertdone) = self.__ensure_helper(self.root, row, namemapping, False)
        if not insertdone:
            raise ValueError("Member already present - nothing inserted")
        self._after_insert(row, namemapping, key)
        return key

    def _before_insert(self, row, namemapping):
        return None

    def _after_insert(self, row, namemapping, newkeyvalue):
        pass

    def lookuprow(self, row, namemapping={}, fullrow=False):
        """Perform a lookup followed by a getbykey. Given a row with
        the lookupatts, a row with all attributes is thus returned
        if it exists in the dimension table. Otherwise, a row where
        all values (including the key) are None is returned. In both cases,
        the fullrow argument decides if the returned dict should have keys
        for only the lowest level or for all levels.

        Arguments:

        - row: A dict which must contain at least the lookupatts. All other
          items are ignored. The dict is not modified.
        - namemapping: an optional namemapping (see module's documentation).
        - fullrow: a flag deciding if the full row (with data from
          all tables in the snowflake) should be returned. If False,
          only data from the lowest level in the hierarchy (i.e., the table
          the closest to the fact table) is returned. Default: False
        """
        res = self._before_lookuprow(row, namemapping, fullrow)
        if res is not None:
            return res
        res = self.getbykey(self.lookup(row, namemapping, fullrow))
        self._after_lookuprow(row, namemapping, fullrow, res)
        return res

    def _before_lookuprow(self, row, namemapping, fullrow):
        return None

    def _after_lookuprow(self, row, namemapping, fullrow, resultrow):
        pass

    def endload(self):
        """Finalize the load."""

    def __ensure_helper(self, dimension, row, namemapping, insertdone):
        # NB: Has side-effects: Key values are set for all dimensions
        key = None
        retry = False
        try:
            key = dimension.lookup(row, namemapping)
        except KeyError:
            retry = True  # it can happen that the keys for the levels above
            # aren't there yet but should be used as lookup
            # attributes in dimension.
            # Below we find them and we should then try a
            # lookup again before we move on to do an insertion
        if key is not None:
            row[(namemapping.get(dimension.key) or dimension.key)] = key
            return (key, insertdone)
        # Else recursively get keys for refed tables and then insert
        for refed in self.refs.get(dimension, []):
            (key, insertdone) = self.__ensure_helper(
                refed, row, namemapping, insertdone
            )
            # We don't need to set the key value in the row as this already
            # happened in the recursive step.

        # We set insertdone = True to know later that we actually
        # inserted something
        if retry or self.expectboguskeyvalues:
            # The following is similar to
            #   key = dimension.ensure(row, namemapping)
            # but we set insertdone here.
            key = dimension.lookup(row, namemapping)
            if key is None:
                key = dimension.insert(row, namemapping)
                insertdone = True
        else:
            # We don't need to lookup again since no attributes were
            # missing (no KeyError) and we don't expect bogus values.
            # So we can proceed directly to do an insert.
            key = dimension.insert(row, namemapping)
            insertdone = True

        row[(namemapping.get(dimension.key) or dimension.key)] = key
        return (key, insertdone)

    def scdensure(self, row, namemapping={}):
        """Lookup or insert a version of a slowly changing dimension member.

        .. Warning::
           Still experimental!!! For now we require that only the
           root is a SlowlyChangingDimension.

        .. Note:: Has side-effects on the given row.

        Arguments:

        - row: a dict containing the attributes for the member. Key is not
          required to be present but will be added using idfinder if
          missing.
        - namemapping: an optional namemapping (see module's documentation).
        """
        # Still experimental!!! For now we require that only the
        # root is a SlowlyChangingDimension.
        # If we were to allow other nodes to be SCDs, we should require
        # that those between those nodes and the root (incl.) were also
        # SCDs.
        for dim in self.levels.get(1, []):
            (keyval, _) = self.__ensure_helper(dim, row, namemapping, False)
            row[(namemapping.get(dim.key) or dim.key)] = keyval

        row[(namemapping.get(self.root.key) or self.root.key)] = self.root.scdensure(
            row, namemapping
        )
        return row[(namemapping.get(self.root.key) or self.root.key)]
