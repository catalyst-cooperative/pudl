import collections
import gzip
import json
import pathlib
import pickle

HERE = pathlib.Path(__file__).resolve().parents[1]
objs = set(json.load(gzip.open(HERE / "convert/refs.json.gz"))["objects"])
po = pickle.load(
    pathlib.Path(HERE / "sphinx-site/.doctrees/environment.pickle").open("rb")
).domaindata["py"]["objects"]
miss = sorted(o for o in po if o not in objs)
print(
    len(po),
    "old;",
    len(miss),
    "missing",
    collections.Counter(po[m].objtype for m in miss),
)
print([m for m in miss if ".__" not in m][:60])
