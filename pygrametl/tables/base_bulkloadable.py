"""This module contains the shared base class for bulkloadable tables."""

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

import locale
import tempfile
from os import path
from sys import version_info

import pygrametl


class _BaseBulkloadable(object):
    """Common functionality for bulkloadable tables"""

    def __init__(
        self,
        name,
        atts,
        bulkloader,
        fieldsep="\t",
        rowsep="\n",
        nullsubst=None,
        tempdest=None,
        bulksize=500000,
        usefilename=False,
        strconverter=pygrametl.getdbfriendlystr,
        encoding=None,
        dependson=(),
    ):
        r"""Arguments:

        - name: the name of the table in the DW.
        - atts: a sequence of the bulkloadable tables' attribute names.
        - bulkloader: A method
          m(name, attributes, fieldsep, rowsep, nullsubst, tempdest) that
          is called to load data from a temporary file into the DW. The
          argument "attributes" is a list of the names of the columns to
          insert values into and show the order in which the attribute
          values appear in the temporary file.  The rest of the arguments
          are similar to those arguments with identical names that are given
          to _BaseBulkloadable.__init__ as described here. The argument
          "tempdest" can, however, be 1) a string with a filename or
          2) a file object. This is determined by the usefilename argument
          to _BaseBulkloadable.__init__ (see below).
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
          bulkloader by its name instead of as a file-like object.
          Default: False
        - strconverter: a method m(value, nullsubst) -> str to convert
          values into strings that can be written to the temporary file and
          eventually bulkloaded. Default: pygrametl.getdbfriendlystr
        - encoding: a string with the encoding to use. If None,
          locale.getpreferredencoding() is used. This argument is
          ignored under Python 2! Default: None
        - dependson: a sequence of other bulkloadble tables that should
          be loaded before this instance does bulkloading (e.g., if
          a fact table has foreign keys to some bulkloaded dimension
          tables). Default: ()
        """

        self.name = name
        self.atts = atts
        self.__close = False
        if tempdest is None:
            self.__close = True
            self.__namedtempfile = tempfile.NamedTemporaryFile()
            tempdest = self.__namedtempfile.file
            self.__filename = self.__namedtempfile.name
        else:
            if usefilename and not path.exists(tempdest.name):
                raise ValueError(
                    "Usefilename cannot be used with invalid "
                    "tempdest path '%s'" % tempdest.name
                )
            self.__filename = tempdest.name
        self.fieldsep = fieldsep
        self.rowsep = rowsep
        self.nullsubst = nullsubst
        self.bulkloader = bulkloader
        self.tempdest = tempdest

        self.bulksize = bulksize
        self.usefilename = usefilename
        self.strconverter = strconverter
        if encoding is not None:
            self.encoding = encoding
        else:
            self.encoding = locale.getpreferredencoding()

        # Ensure objects that are not tables, are not silently removed
        if not (set(dependson) <= set(pygrametl._alltables)):
            raise ValueError("Dependson must contain tables only")
        self.dependson = [d for d in dependson if hasattr(d, "_bulkloadnow")]

        if version_info[0] == 2:
            # Python 2: We ignore the specified encoding
            self._tobytes = lambda data, encoding: data
        else:
            # Python 3: We make _tobytes use the specified encoding:
            self._tobytes = lambda data, encoding: bytes(data, encoding)

        self.__count = 0
        self.__ready = True

    def __preparetempfile(self):
        self.__namedtempfile = tempfile.NamedTemporaryFile()
        self.tempdest = self.__namedtempfile.file
        self.__filename = self.__namedtempfile.name
        self.__ready = True

    @property
    def awaitingrows(self):
        """Return the amount of rows awaiting to be loaded into the table"""
        return self.__count

    def insert(self, row, namemapping={}):
        """Insert (eventually) a row into the table.

        Arguments:

        - row: a dict at least containing values for each of the tables'
          attributes.
        - namemapping: an optional namemapping (see module's documentation).
        """

        if not self.__ready:
            self.__preparetempfile()
        rawdata = [row[namemapping.get(att) or att] for att in self.atts]
        data = [self.strconverter(val, self.nullsubst) for val in rawdata]
        try:
            line = self.fieldsep.join(data)
        except TypeError as e:
            expl = "Could not join values into a single string"
            if self.nullsubst is None and None in rawdata:
                expl += ". A nullsubst must be defined."
            raise TypeError(expl, e)
        self.__count += 1
        self.tempdest.write(self._tobytes("%s%s" % (line, self.rowsep), self.encoding))
        if self.__count == self.bulksize:
            self._bulkloadnow()

    def _bulkloadnow(self):
        if self.__count == 0:
            return

        for b in self.dependson:
            b._bulkloadnow()

        self.tempdest.flush()
        self.tempdest.seek(0)
        self.bulkloader(
            self.name,
            self.atts,
            self.fieldsep,
            self.rowsep,
            self.nullsubst,
            self.usefilename and self.__filename or self.tempdest,
        )
        self.tempdest.seek(0)
        self.tempdest.truncate(0)
        self.__count = 0

    def endload(self):
        """Finalize the load."""
        self._bulkloadnow()
        if self.__close:
            try:
                self.__namedtempfile.close()
            except OSError:
                pass  # may happen if the instance was decoupled
            self.__ready = False

    def _decoupled(self):
        if self.__close:
            # We need to make a private tempfile
            self.__namedtempfile = tempfile.NamedTemporaryFile()
            self.tempdest = self.__namedtempfile.file
            self.__filename = self.__namedtempfile.name
