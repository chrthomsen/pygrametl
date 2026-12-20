"""This module contains the AccumulatingSnapshotFactTable class."""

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

from .fact_table import FactTable


class AccumulatingSnapshotFactTable(FactTable):
    """A class for accessing and updating an accumulating fact table in the DW.
    Facts in an accumulating fact table can be updated. The class does
    no caching and all lookups and updates are sent to the DBMS (and an
    index on the keyrefs should thus be considered).
    """

    def __init__(
        self,
        name,
        keyrefs,
        otherrefs,
        measures=(),
        ignorenonerefs=True,
        ignorenonemeasures=True,
        factexpander=None,
        targetconnection=None,
    ):
        """Arguments:

        - name: the name of the fact table in the DW.
        - keyrefs: a sequence of attribute names that constitute the
          primary key of the fact tables. This is a subset of the dimension
          references and these references are not allowed to be updated.
        - otherrefs: a sequence of dimension references that can be updated.
        - measures: a possibly empty sequence of measure names. Default: ()
        - ignorenonerefs: A flag deciding if None values for attributes in
          otherrefs are ignored when doing an update. If True (default), the
          existing value in the database will not be overwritten by a None.
        - ignorenonemeasures: A flag deciding if None values for attributes
          in measures are ignored when doing an update. If True (default),
          the existing value in the database will not be overwritten by a
          None.
        - factexpander: A function(row, namemapping, set of names of updated
          attributes). This function is called by the ensure method before
          it calls the update method if a row has been changed. This is,
          e.g., practical if lag measures should be computed before the row
          in the fact table is updated. The function should make its
          changes directly on the passed row.
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.
        """

        FactTable.__init__(
            self,
            name=name,
            keyrefs=keyrefs,
            measures=otherrefs + measures,
            targetconnection=targetconnection,
        )

        self.measures = measures  # FactTable.__init__ set it to otherrefs+measures
        self.otherrefs = otherrefs
        self.ignorenonerefs = ignorenonerefs
        self.ignorenonemeasures = ignorenonemeasures
        self.factexpander = factexpander

    # insert and lookup are inherited from FactTable

    def ensure(self, row, namemapping={}):
        """Lookup the given row. If that fails, insert it. If found, see
        if values for attributes in otherrefs or measures have changed and
        update the found row if necessary (note that values for attributes
        in keyrefs are not allowed to change). If an update is necessary
        and a factexpander is defined, the row will first be updated with
        any missing otherrefs/measures and the factexpander will be run on
        it. Return nothing.

        Arguments:

        - row: the row to insert or update if needed. Must contain the
          keyrefs attributes. For missing attributes from otherrefs and
          measures, the value is set to None if the row has to be
          inserted.
        - namemapping: an optional namemapping (see module's documentation).
        """
        oldrow = self.lookup(row, namemapping)
        if not oldrow:
            if (self.otherrefs + self.measures) - row.keys():
                # some keys are missing in row; fix it in a copy and use that
                row = pygrametl.copy(row, **namemapping)
                namemapping = {}
                for att in self.otherrefs + self.measures:
                    if att not in row:
                        row[att] = None
            self.insert(row, namemapping)
            return
        else:
            updated = self.__differences(oldrow, row, namemapping)
            if updated:
                if self.factexpander:
                    self.__addmissingkeys(row, namemapping, oldrow)
                    self.factexpander(row, namemapping, updated)
                    updated = self.__differences(oldrow, row, namemapping)
                self.__doupdates(row, namemapping, updated)

    def __differences(self, oldrow, newrow, namemapping):
        # finds differences between oldrow and newrow wrt. otherrefs and
        # measures (namemapping is used for newrow only)
        differences = set()
        self.__diffhelper(
            oldrow,
            newrow,
            namemapping,
            self.otherrefs,
            self.ignorenonerefs,
            differences,
        )
        self.__diffhelper(
            oldrow,
            newrow,
            namemapping,
            self.measures,
            self.ignorenonemeasures,
            differences,
        )
        return differences

    def __diffhelper(self, oldrow, newrow, namemapping, atts, ignorenone, res):
        for a in atts:
            newa = namemapping.get(a) or a
            if newrow.get(newa) != oldrow.get(a) and (
                newrow.get(newa) is not None or not ignorenone
            ):
                res.add(a)

    def __addmissingkeys(self, row, namemappingfornew, oldrow):
        for key in self.all:
            mappedkey = namemappingfornew.get(key) or key
            if mappedkey not in row:
                row[mappedkey] = oldrow[key]

    def update(self, row, namemapping={}):
        oldrow = self.lookup(row, namemapping)
        updated = self.__differences(oldrow, row, namemapping)
        if updated:
            self.__doupdates(row, namemapping, updated)

    def __doupdates(self, newrow, namemapping, updated):
        updatesql = (
            "UPDATE "
            + self.name
            + " SET "
            + ",".join(["%s = %%(%s)s" % (self.quote(a), a) for a in updated])
            + " WHERE "
            + " AND ".join(["%s = %%(%s)s" % (self.quote(k), k) for k in self.keyrefs])
        )
        self.targetconnection.execute(updatesql, newrow, namemapping)
