"""This module contains the MappingStep class."""

# Copyright (c) 2009-2020, Aalborg University (pygrametl@cs.aau.dk)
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

from .step import Step


class MappingStep(Step):
    """A Step that applies functions to attributes in rows."""

    def __init__(self, targets, requiretargets=True, next=None, name=None):
        """Arguments:

        - targets: A sequence of (name, function) pairs. For each element,
          row[name] is set to function(row[name]) for each row given to the
          step.
        - requiretargets: A flag that decides if a KeyError should be raised
          if a name from targets does not exist in a row. If True, a
          KeyError is raised, if False the missing attribute is ignored and
          not set. Default: True
        - next: The default next step to use. This should be 1) an instance
          of a Step, 2) the name of a Step, or 3) None.
          If if is a name, the next step will be looked up dynamically
          each time. If it is None, no default step will exist and rows
          will not be passed on. Default: None
        - name: A name for the Step instance. This is used when another
          Step (implicitly or explicitly) passes on rows. If two instanes
          have the same name, the name is mapped to the instance that was
          created the latest. Default: None
        """
        Step.__init__(self, worker=None, next=next, name=name)
        self.targets = targets
        self.requiretargets = requiretargets

    def defaultworker(self, row):
        for element, function in self.targets:
            if element in row:
                row[element] = function(row[element])
            elif self.requiretargets:
                raise KeyError("%s not found in row" % (element,))
