"""This module contains the DecoupledDimension class."""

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

from .decoupled import Decoupled


class DecoupledDimension(Decoupled):
    """A Dimension-like class that enables parallelism by executing all
    operations on a given Dimension in a separate, dedicated process
    (that Dimension is said to be "decoupled"). Methods take the same
    arguments as the those on the decoupled Dimension.
    """

    def __init__(
        self,
        dim,
        returnvalues=True,
        consumes=(),
        attstoconsume=(),
        batchsize=500,
        queuesize=200,
    ):
        """Arguments:

        - dim: the Dimension object to use in a separate process.
        - returnvalues: decides if return values from method calls on dim
          should be kept such that they can be fetched by the caller or
          another Decoupled instance.
        - consumes: a sequence of Decoupled objects from which to fetch
          returnvalues (that are used to replace FutureResults in
          arguments).
          Default: ()
        - attstoconsume: a sequence of the attribute names in rows that
          should have FutureResults replaced by actual return values. Does
          not have to be given, but may improve performance when given.
          Default: ()
        - batchsize: the size of batches (grouped method calls) transferred
          between the processes. NB: Large values do not necessarily give
          good performance.
          Default: 500
        - queuesize: the maximum amount of waiting batches. Infinite if
          less than or equal to 0. NB: Large values do not necessarily give
          good performance.
          Default: 200
        """
        Decoupled.__init__(
            self,
            obj=dim,
            returnvalues=returnvalues,
            consumes=consumes,
            directupdatepositions=tuple([(0, a) for a in attstoconsume]),
            batchsize=batchsize,
            queuesize=queuesize,
            autowrap=False,
        )

        if dim in pygrametl._alltables:
            pygrametl._alltables.remove(dim)  # We add self instead...
        pygrametl._alltables.append(self)

    def lookup(self, row, namemapping={}):
        """Invoke lookup on the decoupled Dimension in the separate process"""
        return self._enqueue("lookup", row, namemapping)

    def getbykey(self, keyvalue, *rest):
        """Invoke getbykey on the decoupled Dimension in the separate
        process"""
        return self._enqueue("getbykey", keyvalue, *rest)

    def getbyvals(self, row, namemapping={}, *rest):
        "Invoke getbyvals on the decoupled Dimension in the separate process"
        return self._enqueue("getbyvals", row, namemapping, *rest)

    def insert(self, row, namemapping={}):
        """Invoke insert on the decoupled Dimension in the separate process"""
        return self._enqueue("insert", row, namemapping)

    def ensure(self, row, namemapping={}):
        """Invoke ensure on the decoupled Dimension in the separate process"""
        return self._enqueue("ensure", row, namemapping)

    def lookuprow(self, row, namemapping={}):
        """Invoke lookuprow on the decoupled Dimension in the separate process"""
        return self._enqueue("lookuprow", row, namemapping)

    def endload(self):
        """Invoke endload on the decoupled Dimension in the separate process and
        return when all waiting method calls have been executed
        """
        # first add 'endload' to the batch and then send the batch
        self._enqueuenoreturn("endload")
        self._endbatch()
        self._join()

    def scdensure(self, row, namemapping={}):
        "Invoke scdensure on the decoupled Dimension in the separate process"
        if hasattr(self._obj, "scdensure"):
            return self._enqueue("scdensure", row, namemapping)
        else:
            raise AttributeError("The object does not support scdensure")
