"""Stage the full StudyChat population (2214 sessions, no hash-subset cap) as processed/eab/studychat/full_pop
(same staging code as the 727-session smoke_v2 subset). Public data only."""
import os, sys
CODE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, CODE)
from eab import stage as ST
summ, params = ST.stage("studychat", "full_pop", sids=None)
ST.materialize_api(ST.wdir("studychat", "full_pop"))
print({k: summ[k] for k in ("sessions", "requests", "messages", "api_view_bytes", "message_view_bytes")})
