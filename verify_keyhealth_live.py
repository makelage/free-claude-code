"""Verify live key-health aggregation: badge from ModelCooldown over the
provider's CONFIGURED models only; history stays read-only."""

from types import SimpleNamespace

from free_claude_code.core.model_cooldown import ModelCooldown
from free_claude_code.core.key_health import KeyHealthTracker, key_health_report
from free_claude_code.config.model_refs import ModelFallback


class FakeSettings:
    # provider "p": 3 configured models (a/b/c); "q" has none configured.
    providers = {
        "p": SimpleNamespace(api_keys=[1, 2, 3]),
        "q": SimpleNamespace(api_keys=[1]),
    }
    custom_providers = []
    model = (
        ModelFallback(model="p/a"),
        ModelFallback(model="p/b"),
        ModelFallback(model="p/c"),
    )
    model_fable = None
    model_opus = None
    model_sonnet = None
    model_haiku = None
    model_fallbacks = None


settings = FakeSettings()
mc = ModelCooldown()
tr = KeyHealthTracker()

# key 1: only model a in cooldown -> healthy (b/c still free)
for _ in range(3):
    mc.record_failure("p", "a", 1)
# key 2: all 3 configured models in cooldown -> rate_limited
for m in ("a", "b", "c"):
    for _ in range(3):
        mc.record_failure("p", m, 2)
# key 3: never succeeded, 3 non-429 failures -> dead_suspect (no cooldown: only 1 model, 2 fails)
mc.record_failure("p", "a", 3)
mc.record_failure("p", "b", 3)
tr.record_failure("p", 3, kind="invalid_request")
tr.record_failure("p", 3, kind="invalid_request")
tr.record_failure("p", 3, kind="invalid_request")
# q: no configured models -> idle
tr.record_success("q", 1)

rep = key_health_report(settings, tr, mc)
p = {e["api_key_number"]: e for e in rep["p"]}
q = {e["api_key_number"]: e for e in rep["q"]}

checks = [
    ("p key1 healthy (1/3 cooled)", p[1]["status"] == "healthy" and p[1]["cooled_models"] == 1 and p[1]["configured_models"] == 3),
    ("p key2 rate_limited (3/3 cooled)", p[2]["status"] == "rate_limited" and p[2]["cooled_models"] == 3),
    ("p key3 healthy + dead_suspect", p[3]["status"] == "healthy" and p[3]["dead_suspect"]),
    ("p key1 not dead_suspect", not p[1]["dead_suspect"]),
    ("q key1 idle (no configured models)", q[1]["status"] == "idle" and not q[1]["dead_suspect"]),
]
ok = True
for name, passed in checks:
    print(("PASS " if passed else "FAIL ") + name)
    ok = ok and passed

# 30-min expiry: force one record's cooldown_until into the past -> flips back to healthy
import datetime
rec = mc._records[("p", "c", 2)]
rec.cooldown_until = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=1)
rep2 = key_health_report(settings, tr, mc)
p2 = {e["api_key_number"]: e for e in rep2["p"]}
print(("PASS " if p2[2]["status"] == "healthy" and p2[2]["cooled_models"] == 2 else "FAIL ") + "expired cooldown flips key2 back to healthy (2/3 cooled)")
ok = ok and p2[2]["status"] == "healthy"

print("\nALL PASS" if ok else "\nFAILURES PRESENT")
raise SystemExit(0 if ok else 1)
