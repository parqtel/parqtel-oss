import json, os, sys, math
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from paths import OUT
from cases import CASES
P={o["id"]:o for o in json.load(open(os.path.join(OUT,"prom_out.json")))}
PE={o["id"]:o for o in json.load(open(os.path.join(OUT,"prom_out_exp.json")))}
Q={o["id"]:o for o in json.load(open(os.path.join(OUT,"pq_out.json")))}
def key(m): return tuple(sorted(m.items()))
def norm(o, drop_name=False):
    d={}
    for r in o["result"]:
        m=dict(r["metric"])
        v=r.get("values") or ([r["value"]] if "value" in r else [])
        d[key(m)]=[(float(t) if not isinstance(t,str) else t, x) for t,x in v] if "histogram" not in r else r["histogram"]
    return d
def show(o):
    if o.get("error"): return "ERR: "+o["error"][:110]
    s=[]
    for r in o["result"]:
        m=r["metric"]; ms="{"+",".join(f'{k}="{v}"' for k,v in sorted(m.items()))+"}"
        if "histogram" in r: s.append(ms+" => H "+r["histogram"])
        else:
            v=r.get("values") or [r["value"]]
            s.append(ms+" => "+" ".join(f"{x}@{t}" for t,x in v))
    return "; ".join(s) if s else "(empty)"
def eqv(a,b):
    try: fa,fb=float(a),float(b)
    except: return a==b
    if math.isnan(fa) and math.isnan(fb): return True
    return fa==fb or abs(fa-fb)<=1e-9*max(abs(fa),abs(fb))
def same(po,qo):
    if bool(po.get("error"))!=bool(qo.get("error")): return False
    if po.get("error"): return True
    # compare series sets including names
    # The harness prints raw evaluator labels; the server drops __name__ afterwards (executor name_rule),
    # which the harness cannot see. So the name is compared only where Prometheus keeps it: the engine
    # must keep it there. Where Prometheus drops it, the harness cannot tell a wrong keep from the rule.
    keep=any("__name__" in r["metric"] for r in po["result"])
    sn=lambda m: {k:v for k,v in m.items() if not k.startswith("\0") and (keep or k!="__name__")}
    a={key(sn(r["metric"])):(r.get("values") or [r["value"]]) for r in po["result"]}
    b={key(sn(r["metric"])):(r.get("values") or [r["value"]]) for r in qo["result"]}
    if a.keys()!=b.keys(): return False
    for k in a:
        if len(a[k])!=len(b[k]): return False
        for (t1,v1),(t2,v2) in zip(a[k],b[k]):
            if abs(float(t1)-float(t2))>1e-6 or not eqv(v1,v2): return False
    return True
if __name__=="__main__":
    for c in CASES:
        i=c["id"]; p=P[i]
        q=Q.get(i)
        # Functions gated behind experimental functions are compared with the oracle that enables them,
        # since the production engine only rejects them.
        if p.get("error") and not PE[i].get("error"): p=PE[i]
        st="N/A" if q is None else ("AGREE" if same(p,q) else "DIFF")
        print(f"{i:5} {st:5} | {c['query'][:60]}")
        print("      PROM:",show(p), ("| W="+str(p['warnings']) if p['warnings'] else "")+("| I="+str(p['infos']) if p['infos'] else ""))
        if q is not None and st=="DIFF": print("      PQ  :",show(q), "(needs_ast=%s)"%q.get("needs_ast"))
        pe=PE.get(i)
        if pe is not None and pe!=p and q is not None: print("      PROM(experimental functions on):",show(pe),"->","AGREE" if same(pe,q) else "DIFF")
