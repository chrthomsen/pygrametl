"""This module contains helper functions for pygrametl."""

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


def project(atts, row, renaming={}):
    """Create a new dictionary with a subset of the attributes.

    Arguments:

    - atts is a sequence of attributes in row that should be copied to the
      new result row.
    - row is the original dictionary to copy data from.
    - renaming is a mapping of names such that for each k in atts,
      the following holds:

      - If k in renaming then result[k] = row[renaming[k]].
      - If k not in renaming then result[k] = row[k].
      - renaming defaults to {}
    """
    res = {}
    for c in atts:
        if c in renaming:
            res[c] = row[renaming[c]]
        else:
            res[c] = row[c]
    return res


def copy(row, **renaming):
    """Create a copy of a dictionary, but allow renamings.

    Arguments:

    - row the dictionary to copy
    - **renaming allows renamings to be specified in the form
      newname=oldname meaning that in the result, oldname will be
      renamed to newname. The key oldname must exist in the row argument,
      but it can be assigned to several newnames in the result as in
      x='repeated', y='repeated'.
    """
    if not renaming:
        return row.copy()

    tmp = row.copy()
    res = {}
    for k, v in renaming.items():
        res[k] = row[v]
        # needed for renamings like {'x':'repeated', 'y':'repeated'}
        if v in tmp:
            del tmp[v]
    for k in renaming:
        # Avoid overwriting renamed values with old values
        tmp.pop(k, None)
    res.update(tmp)
    return res


def renamefromto(row, renaming):
    """Rename keys in a dictionary.

    For each (oldname, newname) in renaming.items(): rename row[oldname] to
    row[newname].
    """
    if not renaming:
        return row

    for old, new in renaming.items():
        row[new] = row[old]
        del row[old]


rename = renamefromto  # for backwards compatibility


def renametofrom(row, renaming):
    """Rename keys in a dictionary.

    For each (newname, oldname) in renaming.items(): rename row[oldname] to
    row[newname].
    """
    if not renaming:
        return row

    for new, old in renaming.items():
        row[new] = row[old]
        del row[old]


def getint(value, default=None):
    """getint(value[, default]) -> int(value) if possible, else default."""
    try:
        return int(value)
    except Exception:
        return default


def getfloat(value, default=None):
    """getfloat(value[, default]) -> float(value) if possible, else default."""
    try:
        return float(value)
    except Exception:
        return default


def getstr(value, default=None):
    """getstr(value[, default]) -> str(value) if possible, else default."""
    try:
        return str(value)
    except Exception:
        return default


def getstrippedstr(value, default=None):
    """Convert given value to a string and use .strip() on the result.

    If the conversion fails, the given default value is returned.
    """
    try:
        s = str(value)
        return s.strip()
    except Exception:
        return default


def getdbfriendlystr(value, nullvalue="None"):
    """Covert a value into a string that can be accepted by a DBMS.

    None values are converted into the value of the argument nullvalues
    (default: 'None'). Bools are converted into '1' or '0' (instead of
    'True' or 'False' as str would do). Other values are currently just
    converted by means of str.

    """
    if value is None:
        return nullvalue
    elif type(value) is bool:
        if value:
            return "1"
        else:
            return "0"
    else:
        return str(value)


def getsqlfriendlystr(value):
    """Covert a value into a string that can be used in a SQL expression.

    None values are converted to 'NULL'. Strings are surrounded by single
    quotes and all single quotes in the string are escaped by doubling them.
    Other values are currently just converted by means of str.
    """
    if value is None:
        return "NULL"
    elif type(value) is str:
        return "'" + value.replace("'", "''") + "'"
    else:
        return str(value)


def getstrornullvalue(value, nullvalue="None"):
    """Convert a given value different from None to a string.

    If the given value is None, nullvalue (default: 'None') is returned.
    """
    if value is None:
        return nullvalue
    else:
        return str(value)


def getbool(
    value,
    default=None,
    truevalues=frozenset({True, "1", "t", "true", "True"}),
    falsevalues=frozenset({False, "0", "f", "false", "False"}),
):
    """Convert a given value to True, False, or a default value.

    If the given value is in the given truevalues, True is returned.
    If the given value is in the given falsevalues, False is returned.
    Otherwise, the default value is returned.
    """
    if value in truevalues:
        return True
    elif value in falsevalues:
        return False
    else:
        return default


def getdate(targetconnection, ymdstr, default=None):
    """Convert a string of the form 'yyyy-MM-dd' to a Date object.

    The returned Date is in the given targetconnection's format.

    Arguments:
    - targetconnection: a ConnectionWrapper whose underlying module's
      Date format is used
    - ymdstr: the string to convert
    - default: The value to return if the conversion fails
    """
    try:
        (year, month, day) = ymdstr.split("-")
        modref = targetconnection.getunderlyingmodule()
        return modref.Date(int(year), int(month), int(day))
    except Exception:
        return default


def gettimestamp(targetconnection, ymdhmsstr, default=None):
    """Converts a string of the form 'yyyy-MM-dd HH:mm:ss' to a Timestamp.

    The returned Timestamp is in the given targetconnection's format.

    Arguments:

    - targetconnection: a ConnectionWrapper whose underlying module's
      Timestamp format is used
    - ymdhmsstr: the string to convert
    - default: The value to return if the conversion fails
    """
    try:
        (datepart, timepart) = ymdhmsstr.strip().split(" ")
        (year, month, day) = datepart.split("-")
        (hour, minute, second) = timepart.split(":")
        modref = targetconnection.getunderlyingmodule()
        return modref.Timestamp(
            int(year),
            int(month),
            int(day),
            int(hour),
            int(minute),
            int(second),
        )
    except Exception:
        return default


def getvalue(row, name, mapping={}):
    """If name in mapping, return row[mapping[name]], else return row[name]."""
    if name in mapping:
        return row[mapping[name]]
    else:
        return row[name]


def getvalueor(row, name, mapping={}, default=None):
    """Return the value of name from row using a mapping and a default value."""
    if name in mapping:
        return row.get(mapping[name], default)
    else:
        return row.get(name, default)


def setdefaults(row, attributes, defaults=None):
    """Set default values for attributes not present in a dictionary.

    Default values are set for "missing" values, existing values are not
    updated.

    Arguments:

    - row is the dictionary to set default values in
    - attributes is either
        A) a sequence of attribute names in which case defaults must
           be an equally long sequence of these attributes default values or
        B) a sequence of pairs of the form (attribute, defaultvalue) in
           which case the defaults argument should be None
    - defaults is a sequence of default values (see above)
    """
    if defaults and len(defaults) != len(attributes):
        raise ValueError("Lists differ in length")

    if defaults:
        seqlist = zip(attributes, defaults)
    else:
        seqlist = attributes

    for att, defval in seqlist:
        if att not in row:
            row[att] = defval


def rowfactory(source, names, close=True):
    """Generate dicts with key values from names and data values from source.

    The given source should provide A) fetchmany returning the next set of
    rows, B) next() or fetchone() returning a tuple, or C) fetchall()
    returning a sequence of tuples. For each tuple, a dict is constructed
    such that the i'th element in names maps to the i'th value in the
    tuple.

    If close=True (the default), close will be called on source after
    fetching all tuples.

    """
    # Try fetchmany
    if hasattr(source, "fetchmany"):
        try:
            while True:
                rows = source.fetchmany(200)
                if not rows:
                    break
                for row in rows:
                    yield dict(zip(names, row))
        finally:
            if close:
                try:
                    source.close()
                except Exception:
                    pass
        return

    # Try next and fetchone and otherwise fetchall
    nextfunc = getattr(source, "next", None)
    if nextfunc is None:
        nextfunc = getattr(source, "fetchone", None)

    try:
        if nextfunc is not None:
            while True:
                try:
                    tmp = nextfunc()
                    if tmp is None:
                        return
                    else:
                        yield dict(zip(names, tmp))
                except (StopIteration, IndexError):
                    return
        else:
            for row in source.fetchall():
                yield dict(zip(names, row))
    finally:
        if close:
            try:
                source.close()
            except Exception:
                pass


def endload():
    """Signal to all Dimension and FactTable objects that all data is loaded."""
    for t in pygrametl._alltables:
        method = getattr(t, "endload", None)
        if callable(method):
            method()


def today(ignoredtargetconn=None, ignoredrow=None, ignorednamemapping=None):
    """Return the date of the first call this method as a datetime.date object."""
    if pygrametl._today is not None:
        return pygrametl._today
    pygrametl._today = pygrametl.date.today()
    return pygrametl._today


def now(ignoredtargetconn=None, ignoredrow=None, ignorednamemapping=None):
    """Return the time of the first call this method as a datetime.datetime."""
    if pygrametl._now is not None:
        return pygrametl._now
    pygrametl._now = pygrametl.datetime.now()
    return pygrametl._now


def ymdparser(ymdstr):
    """Convert an input with a string representation of the form 'yyyy-MM-dd'
    or a datetime.date or a datetime.datetime to a datetime.date.

    If the input is None, the return value is also None.
    If the input is a datetime.date, it is returned.
    If the input is a datetime.datetime, its date is returned.
    Else the input is cast to str and quotes are stripped before it is
    split into the different parts needed to create a datetime.date.

    """
    if ymdstr is None:
        return None
    elif isinstance(ymdstr, pygrametl.date):
        return ymdstr
    elif isinstance(ymdstr, pygrametl.datetime):
        return ymdstr.date()
    ymdstr = str(ymdstr).strip("'\"")
    (year, month, day) = ymdstr.split("-")
    return pygrametl.date(int(year), int(month), int(day))


def ymdhmsparser(ymdhmsstr):
    """Convert an input with a string representation of the form
    'yyyy-MM-dd HH:mm:ss' or a datetime.datetime to a datetime.datetime.

    If the input is None, the return value is also None.
    If the input is a datetime.datetime, it is returned.
    Else the input is cast to str and quotes are stripped before it is
    split into the different parts needed to create a datetime.datetime.
    """
    if ymdhmsstr is None:
        return None
    elif isinstance(ymdhmsstr, pygrametl.datetime):
        return ymdhmsstr
    ymdhmsstr = str(ymdhmsstr).strip("'\"")
    (datepart, timepart) = ymdhmsstr.strip().split(" ")
    (year, month, day) = datepart.split("-")
    (hour, minute, second) = timepart.split(":")
    return pygrametl.datetime(
        int(year), int(month), int(day), int(hour), int(minute), int(second)
    )


def datereader(dateattribute, parsingfunction=ymdparser):
    """Return a function that converts a certain dict member to a datetime.date

    When setting, fromfinder for a tables.SlowlyChangingDimension, this
    method can be used for generating a function that picks the relevant
    dictionary member from each row and converts it.

    Arguments:

    - dateattribute: the attribute the generated function should read
    - parsingfunction: the parsing function that converts the string
      to a datetime.date
    """

    def readerfunction(targetconnection, row, namemapping={}):
        atttouse = namemapping.get(dateattribute) or dateattribute
        return parsingfunction(row[atttouse])  # a datetime.date

    return readerfunction


def datetimereader(datetimeattribute, parsingfunction=ymdhmsparser):
    """Return a function that converts a certain dict member to a datetime

    When setting, fromfinder for a tables.SlowlyChangingDimension, this
    method can be used for generating a function that picks the relevant
    dictionary member from each row and converts it.

    Arguments:

    - datetimeattribute: the attribute the generated function should read
    - parsingfunction: the parsing function that converts the string
      to a datetime.datetime
    """

    def readerfunction(targetconnection, row, namemapping={}):
        atttouse = namemapping.get(datetimeattribute) or datetimeattribute
        return parsingfunction(row[atttouse])  # a datetime.datetime

    return readerfunction


def datespan(
    fromdate,
    todate,
    fromdateincl=True,
    todateincl=True,
    key="dateid",
    strings={"date": "%Y-%m-%d", "monthname": "%B", "weekday": "%A"},
    ints={"year": "%Y", "month": "%m", "day": "%d"},
    expander=None,
):
    """Return a generator yielding dicts for all dates in an interval.

    Arguments:

    - fromdate: The lower bound for the date interval. Should be a
      datetime.date or a YYYY-MM-DD formatted string.
    - todate: The upper bound for the date interval. Should be a
      datetime.date or a YYYY-MM-DD formatted string.
    - fromdateincl: Decides if fromdate is included. Default: True
    - todateincl: Decides if todate is included. Default: True
    - key: The name of the attribute where an int (YYYYMMDD) that uniquely
      identifies the date is stored. Default: 'dateid'.
    - strings: A dict mapping attribute names to formatting directives (as
      those used by strftime). The returned dicts will have the specified
      attributes as strings.
      Default: {'date':'%Y-%m-%d', 'monthname':'%B', 'weekday':'%A'}
    - ints: A dict mapping attribute names to formatting directives (as
      those used by strftime). The returned dicts will have the specified
      attributes as ints.
      Default: {'year':'%Y', 'month':'%m', 'day':'%d'}
    - expander: A callable f(date, dict) that is invoked on each created
      dict. Not invoked if None. Default: None
    """

    for arg in (fromdate, todate):
        if not (
            (type(arg) in pygrametl._stringtypes and arg.count("-") == 2)
            or isinstance(arg, pygrametl.date)
        ):
            raise ValueError(
                "fromdate and today must be datetime.dates or "
                + "YYYY-MM-DD formatted strings"
            )

    if type(fromdate) in pygrametl._stringtypes:
        (year, month, day) = fromdate.split("-")
        fromdate = pygrametl.date(int(year), int(month), int(day))

    if type(todate) in pygrametl._stringtypes:
        (year, month, day) = todate.split("-")
        todate = pygrametl.date(int(year), int(month), int(day))

    start = fromdate.toordinal()
    if not fromdateincl:
        start += 1

    end = todate.toordinal()
    if todateincl:
        end += 1

    for i in range(start, end):
        d = pygrametl.date.fromordinal(i)
        res = {}
        res[key] = int(d.strftime("%Y%m%d"))
        for att, attformat in strings.items():
            res[att] = d.strftime(attformat)
        for att, attformat in ints.items():
            res[att] = int(d.strftime(attformat))
        if expander is not None:
            expander(d, res)
        yield res


def toupper(s):
    return s.upper()


def tolower(s):
    return s.lower()


def keepasis(s):
    return s


def getdefaulttargetconnection():
    """Return the default target connection"""
    return pygrametl._defaulttargetconnection
