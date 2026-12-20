"""This module contains the BatchFactTable class."""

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


class BatchFactTable(FactTable):
    """A class for accessing a fact table in the DW. This class performs
    performs insertions in batches.
    """

    def __init__(
        self,
        name,
        keyrefs,
        measures=(),
        batchsize=10000,
        usemultirow=False,
        targetconnection=None,
    ):
        """Arguments:

        - name: the name of the fact table in the DW.
        - keyrefs: a sequence of attribute names that constitute the
          primary key of the fact tables (i.e., the dimension references).
        - measures: a possibly empty sequence of measure names. Default: ()
        - batchsize: an int deciding how many insert operations should be
          done in one batch. Default: 10000
        - usemultirow: load batches with an INSERT INTO name VALUES statement
          instead of executemany(). WARNING: single quotes are automatically
          escaped. Other forms of sanitization must be manually performed.
        - targetconnection: The ConnectionWrapper to use. If not given,
          the default target connection is used.

        """
        FactTable.__init__(
            self,
            name=name,
            keyrefs=keyrefs,
            measures=measures,
            targetconnection=targetconnection,
        )

        self.__batchsize = batchsize
        self.__batch = []
        if usemultirow:
            self.__insertnow = self.__insertmultirow
            self.__basesql = self.insertsql[: self.insertsql.find(" (") + 1]
            self.__rowtovalue = lambda row: (
                "("
                + ",".join(pygrametl.getsqlfriendlystr(row[c]) for c in self.all)
                + ")"
            )
        else:
            self.__insertnow = self.__insertexecutemany

    def _before_insert(self, row, namemapping):
        self.__batch.append(pygrametl.project(self.all, row, namemapping))
        if len(self.__batch) == self.__batchsize:
            self.__insertnow()
        return True  # signal that we did something

    def _before_lookup(self, keyvalues, namemapping):
        self.__insertnow()

    def endload(self):
        """Finalize the load."""
        self.__insertnow()

    def __insertmultirow(self):
        if self.__batch:
            values = map(self.__rowtovalue, self.__batch)
            insertsql = self.__basesql + ",".join(values)
            self.targetconnection.execute(insertsql)
            self.__batch = []

    def __insertexecutemany(self):
        if self.__batch:
            self.targetconnection.executemany(self.insertsql, self.__batch)
            self.__batch = []

    @property
    def awaitingrows(self):
        """Return the amount of rows awaiting to be loaded into the table"""
        return len(self.__batch)
