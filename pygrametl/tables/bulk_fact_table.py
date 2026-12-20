"""This module contains the BulkFactTable class."""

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


class BulkFactTable(_BaseBulkloadable):
    """Class for addition of facts to a fact table. Reads are not supported."""

    def __init__(
        self,
        name,
        keyrefs,
        measures,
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

        - name: the name of the fact table in the DW.
        - keyrefs: a sequence of attribute names that constitute the
          primary key of the fact tables (i.e., the dimension references).
        - measures: a possibly empty sequence of measure names.
        - bulkloader: A method
          m(name, attributes, fieldsep, rowsep, nullsubst, tempdest) that
          is called to load data from a temporary file into the DW. The
          argument "attributes" is the combination of keyrefs and measures
          (i.e., a list of the names of the columns to insert values into)
          and show the order in which the attribute values appear in the
          temporary file.  The rest of the arguments are similar to those
          arguments with identical names that are given to
          BulkFactTable.__init__ as described here. The argument "tempdest"
          can, however, be 1) a string with a filename or 2) a file
          object. This is determined by the usefilename argument to
          BulkFactTable.__init__ (see below).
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
          also necessary if the bulkloader runs in another process
          (for example, when if the BulkFactTable is wrapped by a
          DecoupledFactTable and invokes the bulkloader on a shared
          connection wrapper). Default: False
        - strconverter: a method m(value, nullsubst) -> str to convert
          values into strings that can be written to the temporary file and
          eventually bulkloaded. Default: pygrametl.getdbfriendlystr
        - encoding: a string with the encoding to use. If None,
          locale.getpreferredencoding() is used. This argument is
          ignored under Python 2! Default: None
        - dependson: a sequence of other bulkloadble tables that should
          be bulkloaded before this instance does bulkloading (e.g., if
          the fact table has foreign keys to some bulk-loaded dimension
          table). Default: ()
        """
        self.keyrefs = keyrefs
        self.measures = measures
        self.all = [k for k in keyrefs] + [m for m in measures]

        # This class does not do much in itself, but looks like a FactTable with
        # keyrefs and measures.
        _BaseBulkloadable.__init__(
            self,
            name=name,
            atts=[k for k in keyrefs] + [m for m in measures],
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

        pygrametl._alltables.append(self)
