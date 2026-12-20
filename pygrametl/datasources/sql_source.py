"""This module contains the SQLSource class."""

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


class SQLSource(object):
    """A class for iterating the result set of a single SQL query."""

    def __init__(
        self,
        connection,
        query,
        names=(),
        initsql=None,
        cursorarg=None,
        parameters=None,
        fetchsize=500,
    ):
        """Arguments:

        - connection: the PEP 249 connection to use. NOT a
          ConnectionWrapper!
        - query: the query that generates the result
        - names: names of attributes in the result. If not set,
          the names from the database are used. Default: ()
        - initsql: SQL that is executed before the query. The result of this
          initsql is not returned. Default: None.
        - cursorarg: if not None, this argument is used as an argument when
          the connection's cursor method is called. Default: None.
        - parameters: if not None, this sequence or mapping of parameters
          will be sent when the query is executed.
        - fetchsize: The amount of rows to fetch into memory for each round trip to the source.
          All rows will be fetched at once if fetchsize is set to 0 or less.
        """
        self.connection = connection
        if cursorarg is not None:
            self.cursor = connection.cursor(cursorarg)
        else:
            self.cursor = connection.cursor()
        if initsql:
            self.cursor.execute(initsql)
        self.query = query
        self.names = names
        self.executed = False
        self.parameters = parameters
        self.fetchsize = fetchsize

    def __iter__(self):
        try:
            if not self.executed:
                if self.parameters:
                    self.cursor.execute(self.query, self.parameters)
                else:
                    self.cursor.execute(self.query)
                names = None
                if self.names or self.cursor.description:
                    names = self.names or [t[0] for t in self.cursor.description]
            while True:
                if self.fetchsize <= 0:
                    data = self.cursor.fetchall()
                else:
                    data = self.cursor.fetchmany(self.fetchsize)

                if not data:
                    break
                if not names:
                    # We do this to support cursor objects that only have
                    # a meaningful .description after data has been fetched.
                    # This is, for example, the case when using a named
                    # psycopg2 cursor.
                    names = [t[0] for t in self.cursor.description]
                if len(names) != len(data[0]):
                    raise ValueError(
                        "Incorrect number of names provided. "
                        + "%d given, %d needed." % (len(names), len(data[0]))
                    )
                for row in data:
                    yield dict(zip(names, row))

                # It is not well defined in PEP 249 what fetchall will do if called twice
                # Therefore it is safest to break the loop if fetchall is used
                if self.fetchsize <= 0:
                    break
        finally:
            try:
                self.cursor.close()
            except Exception:
                pass
