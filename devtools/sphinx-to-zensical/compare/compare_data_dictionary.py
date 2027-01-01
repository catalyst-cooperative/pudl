import sys

sys.argv = ["x"]
import collections
import re

import compare_pages as full

r = full.job("data_dictionaries/pudl_db.html")
print(
    r[1],
    "missing ids",
    len(r[2]),
    [
        i
        for i in r[2]
        if not re.match("(usage-warnings|additional-details|access-methods|columns)", i)
    ][:10],
)
print(len(r[3]))
print(collections.Counter((d[1], d[2]) for d in r[3]).most_common(25))
