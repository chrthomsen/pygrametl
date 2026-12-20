"""This module contains the SubprocessFactTable class."""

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

import sys
from subprocess import PIPE, Popen
from time import sleep

import pygrametl


class SubprocessFactTable(object):
    """Class for addition of facts to a subprocess.

    The subprocess can, e.g., be a logger or bulkloader. Reads are not
    supported.

    Note that a created instance can not be used when endload() has been
    called (and endload() is called from pygrametl.commit()).
    """

    def __init__(
        self,
        keyrefs,
        measures,
        executable,
        initcommand=None,
        endcommand=None,
        terminateafter=-1,
        fieldsep="\t",
        rowsep="\n",
        nullsubst=None,
        strconverter=pygrametl.getdbfriendlystr,
        buffersize=16384,
    ):
        r"""Arguments:

        - keyrefs: a sequence of attribute names that constitute the
          primary key of the fact table (i.e., the dimension references).
        - measures: a possibly empty sequence of measure names. Default: ()
        - executable: The subprocess to start.
        - initcommand: If not None, this command is written to the
          subprocess before any data.
        - endcommand: If not None, this command is written to the subprocess
          after all data has been written.
        - terminateafter: If greater than or equal to 0, the subprocess
          is terminated after this amount of seconds after the pipe to
          the subprocess is closed.
        - fieldsep: a string used to separate fields in the output
          sent to the subprocess. Default: '\t
        - rowsep: a string used to separate rows in the output sent to the
          subprocess. Default: '\n'
        - nullsubst: an optional string used to replace None values.
          If nullsubst=None, no substitution takes place. Default: None
        - strconverter: a method m(value, nullsubst) -> str to convert
          values into strings that can be written to the subprocess.
          Default: pygrametl.getdbfriendlystr
        """

        self.all = [k for k in keyrefs] + [m for m in measures]
        self.keyrefs = keyrefs
        self.measures = measures
        self.endcommand = endcommand
        self.terminateafter = terminateafter
        self.fieldsep = fieldsep
        self.rowsep = rowsep
        self.strconverter = strconverter
        self.nullsubst = nullsubst
        self.process = Popen(executable, bufsize=buffersize, shell=True, stdin=PIPE)
        self.pipe = self.process.stdin

        if initcommand is not None:
            self.pipe.write(initcommand)

        pygrametl._alltables.append(self)

    def insert(self, row, namemapping={}):
        """Insert a fact into the fact table.

        Arguments:

        - row: a dict at least containing values for the keys and measures.
        - namemapping: an optional namemapping (see module's documentation).
        """
        rawdata = [row[namemapping.get(att) or att] for att in self.all]
        data = [self.strconverter(val, self.nullsubst) for val in rawdata]
        self.pipe.write("%s%s" % (self.fieldsep.join(data), self.rowsep))

    def endload(self):
        """Finalize the load."""
        if self.endcommand is not None:
            self.pipe.write(self.endcommand)

        self.pipe.close()
        if self.terminateafter >= 0:
            sleep(self.terminateafter)
            self.process.terminate()
        else:
            self.process.wait()

    def _decoupling(self):
        """Raise a TypeError to avoid decoupling (does not happen in Jython)"""
        if sys.platform.startswith("java"):
            # In Jython, we use threads for decoupling and we do not have
            # to prevent it.
            return
        raise TypeError("A SubProcessFactTable cannot be decoupled")
