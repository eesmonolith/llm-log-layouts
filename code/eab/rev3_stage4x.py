"""stage the 1,200-session SWE-rebench subset (scale_4x of scale_v3: first 8 half-blocks in hash order) incl. api.parquet,
used by the arrival-order study with N = 1000 concurrent sessions (no capping at the 300 sessions of full3g)."""
from . import scale3 as S3
from . import stage as ST

w, S0, k = "swe_rebench", 300, 4
tag, n = S3.scale_tag(w, k, S0)
d = S3.make_dir(w, tag, S3.hbs_for(w, k, S0))
ST.materialize_api(d)
print(w, tag, n, d)
