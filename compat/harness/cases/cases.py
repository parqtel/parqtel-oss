# Case definitions shared by the pinned-Prometheus and parqtel harnesses.
H = "H"  # native histogram literal marker
def S(name, vals, step=10, **labels): return dict(name=name, labels=labels, vals=vals, step=step)
CASES = []
def C(id, topic, query, series, at=None, rng=None, note="", parqtel_skip=False, kind="value"):
    CASES.append(dict(id=id, topic=topic, query=query, series=series, at=at, rng=rng, note=note, skip=parqtel_skip, kind=kind))
inc = [0,10,20,30,40,50,60,70,80,90]
# --- rate / increase / delta extrapolation
C("RX1","rate-extrapolation","rate(c[60s])",[S("c",inc)],at=90,note="window (30,90]; first sample 40 is 10s after rangeStart (<110% of 10s avg gap) so extrapolates fully to start: (50+10)/50*50/60")
C("RX2","rate-extrapolation","increase(c[60s])",[S("c",inc)],at=90)
C("RX3","rate-extrapolation","increase(c[60s])",[S("c",[1,11,21,31])],at=30,note="zero-point clamp: durationToZero=30*(1/30)=1s < durationToStart(5s) so start extrapolation is clamped to 1s: 30*(30+1)/30=31")
C("RX4","rate-extrapolation","increase(c[60s])",[S("c",[5,10,15,20])],at=30,note="zero point is 10s away, > half-gap start extrapolation 5s: no clamp. 15*(30+5)/30=17.5")
C("RX5","rate-extrapolation","increase(c[60s])",[S("c",[-5,0,5,10])],at=30,note="first sample negative: clamp branch skipped (Floats[0].F>=0 false)")
for i,e in enumerate([48.9,49,49.1,50]):
    C(f"TH{i+1}","rate-extrapolation-110pct","delta(g[60s])",[S("g",[100,110,120,130])],at=e,note=f"avg sample spacing 10s, threshold 11s. rangeStart = {e-60:g}s, first sample t=0, so the start gap is {60-e:.1f}s. Gap >= 11s is truncated to half a spacing (5s); a smaller gap extends fully.")
C("RX6","rate-extrapolation","increase(c[60s])",[S("c",[0,10,20,30])],at=41,note="right edge: last sample 11s before end, >=11 so half-gap (5s) used")
C("RX7","rate-extrapolation","rate(c[60s])",[S("c",[5])],at=0,note="single sample: no result")
C("RX8","rate-extrapolation","rate(c[60s])",[S("c",[5,5])],at=10,note="two equal samples: 0")
# --- counter resets
C("CR1","counter-resets","increase(c[60s])",[S("c",[100,110,120,0,10,20])],at=50,note="resultFloat=20-100=-80; reset at 120->0 adds 120 => 40; sampled 50s, start gap 10s<11 so full: 40*(50+10)/50=48")
C("CR2","counter-resets","resets(x[60s])",[S("x",[1,0,2,1,0])],at=40,note="strict decrease counted: 1>0,2>1,1>0 => 3")
C("CR3","counter-resets","resets(c[60s])",[S("c",[1,0,0,"NaN",1])],at=40,note="NaN comparisons are false: only 1->0 counts")
C("CR4","counter-resets","changes(x[60s])",[S("x",[1,1,"NaN","NaN",2])],at=40,note="NaN->NaN not a change; 1->NaN and NaN->2 are")
# --- irate / idelta
C("IR1","irate-idelta","irate(c[60s])",[S("c",[5])],at=0,note="<2 samples: dropped")
C("IR2","irate-idelta","irate(c[60s])",[S("c",[5,9,3])],at=20,note="last pair 9->3 is a reset: result is last value 3 over 10s")
C("IR3","irate-idelta","idelta(c[60s])",[S("c",[5,9,3])],at=20,note="idelta never applies reset handling: 3-9=-6")
C("IR4","irate-idelta","idelta(c[60s])",[S("c",[5,3,9])],at=20)
C("IR5","irate-idelta","idelta(c[60s])",[S("c",[5])],at=0)
# --- deriv / predict_linear
C("DV1","deriv-predict","deriv(g[60s])",[S("g",[0,10,20,30])],at=30)
C("DV2","deriv-predict","deriv(g[60s])",[S("g",[1,3,2,4])],at=30,note="OLS slope: cov=190-60*10/4=40, var=1400-60^2/4=500 => 0.08 (endpoint slope would be 0.1)")
C("DV3","deriv-predict","deriv(g[60s])",[S("g",[5])],at=0)
C("DV4","deriv-predict","deriv(g[60s])",[S("g",[7,7,7])],at=20,note="constant y short-circuits to slope 0")
C("DV5","deriv-predict","deriv(g[60s])",[S("g",["Inf","Inf"])],at=10,note="constant +Inf returns NaN")
C("DV6","deriv-predict","deriv(g[60s])",[S("g",[1,"Inf","Inf"])],at=20)
C("PL1","deriv-predict","predict_linear(g[60s], 60)",[S("g",[0,10,20,30])],at=30)
C("PL2","deriv-predict","predict_linear(g[60s], 0)",[S("g",[1,3,2,4])],at=30,note="intercept evaluated at eval time 30: 2.5+0.08*15=3.7")
C("PL3","deriv-predict","predict_linear(g[60s], 0)",[S("g",[1,3,2,4])],at=40,note="same 4 samples, intercept at t=40: 2.5+0.08*25=4.5")
C("PL4","deriv-predict","predict_linear(g[60s], 30+30)",[S("g",[0,10,20,30])],at=30,note="scalar expression as horizon")
C("PL5","deriv-predict","predict_linear(g[60s], 60)",[S("g",[1,1,1,1])],at=30)
# --- lookback / staleness
C("LB1","lookback-staleness","m",[S("m",[1])],at=299,note="sample 299s old: inside 5m")
C("LB2","lookback-staleness","m",[S("m",[1])],at=300,note="sample exactly lookback old: excluded (t <= refTime-lookback)")
C("LB3","lookback-staleness","m",[S("m",[1])],at=301)
C("LB4","lookback-staleness","m",[S("m",[1])],at=299.999)
C("ST1","lookback-staleness","m",[S("m",[1,None,"stale",4])],at=20,note="stale marker at t=20 hides the series at 20 even though a 1 is within lookback")
C("ST2","lookback-staleness","m",[S("m",[1,None,"stale",4])],rng=(0,40,10),note="range: points at 0,10 (=1), 20 absent, 30,40 (=4)")
C("WB1","lookback-staleness","count_over_time(c[60s])",[S("c",[0,10,20,30,40,50,60])],at=60,note="range selector is left-open (mint, maxt]: sample at t=0 excluded")
C("WB2","lookback-staleness","count_over_time(c[60s])",[S("c",[0,10,20,30,40,50,60])],at=59)
# --- step alignment / range query end
x5=[1,2,3,4,5]
C("SA1","step-alignment","x",[S("x",x5)],rng=(0,35,15),note="end not on grid: last step 30")
C("SA2","step-alignment","x",[S("x",x5)],rng=(0,40,20),note="end on grid: final step 40 is included (ts <= end)")
C("SA3","step-alignment","x",[S("x",x5)],rng=(0,40,40),note="single step plus end")
C("SA4","step-alignment","sum_over_time(vector(time())[30s:10s])",[S("x",x5)],at=34,note="subquery steps align to absolute multiples of 10s: 10,20,30")
C("SA5","step-alignment","sum_over_time(vector(time())[30s:10s])",[S("x",x5)],at=30)
# --- NaN / Inf
C("NI1","nan-inf","x / 0",[S("x",[1,2,3])],at=20)
C("NI2","nan-inf","x / 0",[S("x",[0])],at=0)
C("NI3","nan-inf","max(x)",[dict(name="x",labels=dict(s="1"),vals=["NaN"],step=10),dict(name="x",labels=dict(s="2"),vals=[2],step=10)],at=0,note="max/min ignore NaN when a number is present")
C("NI4","nan-inf","min(x)",[dict(name="x",labels=dict(s="1"),vals=["NaN"],step=10),dict(name="x",labels=dict(s="2"),vals=[2],step=10)],at=0)
C("NI5","nan-inf","sum(x)",[dict(name="x",labels=dict(s="1"),vals=["NaN"],step=10),dict(name="x",labels=dict(s="2"),vals=[2],step=10)],at=0)
C("NI6","nan-inf","max(x)",[S("x",["NaN"])],at=0,note="only NaN: result is NaN, not -Inf")
C("NI7","nan-inf","min(x)",[S("x",["Inf"])],at=0,note="single +Inf value")
C("NI8","nan-inf","max_over_time(x[60s])",[S("x",[1,"NaN"])],at=10)
C("NI9","nan-inf","max_over_time(x[60s])",[S("x",["NaN","NaN"])],at=10)
C("NI10","nan-inf","avg_over_time(x[60s])",[S("x",[1,"NaN"])],at=10,note="NaN result is returned, not dropped")
C("NI11","nan-inf","z == 0",[S("z",[0])],at=0,note="comparison true on a 0 value must keep the 0 sample")
C("NI12","nan-inf","z > -1",[S("z",[0])],at=0)
C("NI13","nan-inf","z == z",[S("z",["NaN"])],at=0)
C("NI14","nan-inf","z != 1",[S("z",["NaN"])],at=0)
C("NI15","nan-inf","1 < x",[S("x",[3],a="1")],at=0,note="scalar lhs filter comparison returns the vector sample value, not the scalar")
C("NI16","nan-inf","5 > bool x",[S("x",[3],a="1")],at=0)
C("NI17","nan-inf","3 == x",[S("x",[3],a="1")],at=0)
# --- empty vector rules
C("EV1","empty-vector","absent(nothere)",[S("x",[1])],at=0)
C("EV2","empty-vector","absent(x)",[S("x",[1])],at=0)
C("EV3","empty-vector","absent(nothere{job=~\"a\", env=\"b\"})",[S("x",[1])],at=0,note="only equality matchers become labels")
C("EV4","empty-vector","absent(nothere{job=\"a\", job=\"b\"})",[S("x",[1])],at=0,note="duplicate equality matcher on one name drops the label")
C("EV5","empty-vector","absent(sum(nothere))",[S("x",[1])],at=0)
C("EV6","empty-vector","absent_over_time(nothere[1m])",[S("x",[1])],at=0)
C("EV7","empty-vector","scalar(nothere)",[S("x",[1])],at=0)
C("EV8","empty-vector","scalar(x)",[dict(name="x",labels=dict(a="1"),vals=[1],step=10),dict(name="x",labels=dict(a="2"),vals=[2],step=10)],at=0,note="two series: NaN")
C("EV9","empty-vector","sum(nothere)",[S("x",[1])],at=0)
C("EV10","empty-vector","count(nothere)",[S("x",[1])],at=0)
C("EV11","empty-vector","x + on() nothere",[S("x",[1])],at=0)
C("EV12","empty-vector","x or nothere",[S("x",[1])],at=0)
C("EV13","empty-vector","x unless on() nothere",[S("x",[1])],at=0)
C("EV14","empty-vector","vector(scalar(nothere))",[S("x",[1])],at=0)
# --- __name__ dropping
up=[S("up",[3,3,3],job="x")]
for i,(q,n) in enumerate([("up","bare selector keeps name"),("up offset 0s","offset keeps name"),("up @ 0","@ keeps name"),("last_over_time(up[60s])","last_over_time keeps name"),("first_over_time(up[60s])","first_over_time keeps name"),("rate(up[60s])","range functions drop name"),("max_over_time(up[60s])",""),("changes(up[60s])",""),("abs(up)","instant math drops name"),("ceil(up)",""),("clamp(up, 0, 2)",""),("timestamp(up)",""),("up + 1","arithmetic drops name"),("up > 1","filter comparison keeps name"),("up > bool 1","bool comparison drops name"),("-up","unary minus drops name"),("sum(up)","aggregation drops name"),("sum by (job) (up)",""),("topk(1, up)","topk keeps name"),("count_values(\"v\", up)",""),("sort(up)","sort keeps name"),("up and up","set ops keep name"),("up or up",""),("label_replace(up, \"j\", \"$1\", \"job\", \"(.*)\")","label_replace keeps name"),("label_join(up, \"j\", \"-\", \"job\")","label_join keeps name"),("label_replace(up, \"__name__\", \"y\", \"job\", \"x\")","writing __name__ explicitly keeps it")]):
    C(f"NM{i+1}","name-dropping",q,up,at=20,note=n)
# --- duplicate series
C("DS1","duplicate-series","label_replace(x, \"s\", \"same\", \"s\", \".*\")",[dict(name="x",labels=dict(s="1"),vals=[1],step=10),dict(name="x",labels=dict(s="2"),vals=[2],step=10)],at=0,note="two series collapse to the same labelset")
C("DS2","empty-label-value","label_join(x, \"s\", \"\", \"t\")",[dict(name="x",labels=dict(s="1",t="q"),vals=[1],step=10),dict(name="x",labels=dict(s="2"),vals=[2],step=10)],at=0,note="second series has no t, so the joined value is empty: Prometheus deletes s (empty label == missing label, Builder.Set)")
C("DS3","duplicate-series","sum without (a) (x) + on() x",[dict(name="x",labels=dict(a="1"),vals=[1],step=10),dict(name="x",labels=dict(a="2"),vals=[2],step=10)],at=0)
# --- vector matching cardinality
AB=lambda av,bv: [S("a",av[0],k="1")]+([S("a",av[1],k="1",z="q")] if len(av)>1 else [])+bv
C("VM1","vector-matching","a * on(k) b",[S("a",[1],k="1"),S("a",[2],k="1",z="q"),S("b",[3],k="1")],at=0,note="many on the lhs, one on the rhs, no group_left")
C("VM2","vector-matching","b * on(k) a",[S("a",[1],k="1"),S("a",[2],k="1",z="q"),S("b",[3],k="1")],at=0,note="many on the rhs")
C("VM3","vector-matching","a * on(k) group_left b",[S("a",[1],k="1"),S("b",[3],k="1",i="x"),S("b",[4],k="1",i="y")],at=0,note="group_left needs the 'one' side (rhs) unique")
C("VM4","vector-matching","a + on(k) group_right b",[S("a",[1],k="1"),S("a",[2],k="1",x="y"),S("b",[3],k="1")],at=0)
C("VM5","vector-matching","a * on(k) group_left b",[S("a",[1],k="1"),S("a",[2],k="1",z="q"),S("b",[3],k="1")],at=0,note="group_left keeps all lhs labels; result labelsets stay distinct")
C("VM6","vector-matching","a * on(k) group_left(w) b",[S("a",[1],k="1",z="q"),S("b",[3],k="1",w="r")],at=0,note="include label w copied from rhs; lhs label z kept")
C("VM7","vector-matching","a + on() b",[S("a",[1]),S("b",[2])],at=0)
C("VM8","vector-matching","a == on(k) b",[S("a",[1],k="1"),S("b",[1],k="1")],at=0)
C("VM9","vector-matching","a and on(k) b",[S("a",[1],k="1",z="1"),S("b",[3],k="1",z="2")],at=0,note="set op matches on k only")
C("VM10","vector-matching","a and b",[S("a",[1],k="1",z="1"),S("b",[3],k="1",z="2")],at=0)
C("VM11","vector-matching","a or on(k) b",[S("a",[1],k="1",z="1"),S("b",[3],k="1",z="2")],at=0)
C("VM12","vector-matching","a unless ignoring(z) b",[S("a",[1],k="1",z="1"),S("b",[3],k="1",z="2")],at=0)
C("VM13","vector-matching","a + b",[S("a",[1],k="1"),S("b",[3],k="1")],at=0)
# --- regex anchoring
lr=[S("x",[1],a="foo")]
for i,(q,n) in enumerate([("label_replace(x, \"b\", \"$1\", \"a\", \"fo\")","regex is anchored ^(?s:...)$: 'fo' does not match 'foo'"),("label_replace(x, \"b\", \"v\", \"a\", \"fo|foo\")","alternation inside the anchor"),("label_replace(x, \"b\", \"$1\", \"a\", \"f(o)o\")",""),("label_replace(x, \"b\", \"y-$1\", \"missing\", \"(.*)\")","absent source label is the empty string"),("label_replace(x, \"b\", \"$1x\", \"a\", \"(foo)\")","Go Expand: $1x is group named '1x' -> empty -> label not set"),("label_replace(x, \"b\", \"${1}x\", \"a\", \"(foo)\")",""),("label_replace(x, \"a\", \"\", \"a\", \"foo\")","empty replacement deletes the label"),("label_replace(x, \"b\", \"v\", \"a\", \"(\")","invalid regex is an error"),("label_join(x, \"b\", \"-\", \"a\", \"a\")",""),("label_join(x, \"b\", \"-\", \"a\", \"nope\")","missing source joins as empty"),("label_join(x, \"b\", \"-\")","no sources: empty value, label not set")]):
    C(f"LR{i+1}","regex-anchoring",q,lr,at=0,note=n)
rxs=[dict(name="x",labels=dict(a="foo"),vals=[1],step=10),dict(name="x",labels=dict(a="xfoox"),vals=[2],step=10),dict(name="x",labels=dict(a="fo"),vals=[3],step=10)]
for i,q in enumerate(['x{a=~"fo"}','x{a=~"fo|foo"}','x{a!~"fo"}','x{a=~".*foo.*"}']):
    C(f"RM{i+1}","regex-anchoring-selector",q,rxs,at=0,note="selector regex matchers are fully anchored")
# --- native histograms (prom only)
HS="{{count:4 sum:10 buckets:[1 2 1]}}"
mix=[S("h",[1,H,3])]
C("NH1","native-histogram","rate(h[60s])",mix,at=20,note="float+histogram in one window",parqtel_skip=True)
C("NH2","native-histogram","irate(h[60s])",mix,at=20,parqtel_skip=True)
C("NH3","native-histogram","deriv(h[60s])",mix,at=10,parqtel_skip=True)
C("NH4","native-histogram","avg_over_time(h[60s])",mix,at=20,parqtel_skip=True)
C("NH5","native-histogram","sum_over_time(h[60s])",mix,at=20,parqtel_skip=True)
C("NH6","native-histogram","max_over_time(h[60s])",mix,at=20,parqtel_skip=True)
C("NH7","native-histogram","changes(h[60s])",mix,at=20,parqtel_skip=True)
C("NH8","native-histogram","resets(h[60s])",mix,at=20,parqtel_skip=True)
C("NH9","native-histogram","predict_linear(h[60s], 10)",mix,at=10,parqtel_skip=True)
C("NH10","native-histogram","sum(f)",[S("f",[1],s="a"),S("f",[H],s="b")],at=0,parqtel_skip=True)
C("NH11","native-histogram","max(f)",[S("f",[1],s="a"),S("f",[H],s="b")],at=0,parqtel_skip=True)
C("NH12","native-histogram","avg(f)",[S("f",[1],s="a"),S("f",[H],s="b")],at=0,parqtel_skip=True)
C("NH13","native-histogram","rate(h[60s])",[S("h",[H,"H2"])],at=10,parqtel_skip=True,note="pure histogram counter")
# --- annotations
C("AN1","annotations","rate(c[60s])",[S("c",[0,10])],at=10,note="name without _total/_sum/_count/_bucket")
C("AN2","annotations","rate(c_total[60s])",[S("c_total",[0,10])],at=10)
C("AN3","annotations","increase(c[60s])",[S("c",[0,10])],at=10)
C("AN4","annotations","histogram_quantile(0.5, c)",[S("c",[0,10])],at=10,note="series without le label")
C("AN5","annotations","delta(c[60s])",[S("c",[0,10])],at=10,note="delta is for gauges: no counter-name info")
C("TS1","timestamp-fn","timestamp(up)",[S("up",[3],job="x")],at=20,note="sample is 20s old; timestamp() returns the sample time, not eval time")
C("TS2","timestamp-fn","timestamp(up + 0)",[S("up",[3],job="x")],at=20,note="through an expression the value is the eval time")
for i,(fn,rg) in enumerate([("rate",(30,60,10)),("irate",(30,60,10)),("increase",(30,60,10)),("delta",(30,60,10))]):
    CASES.append(dict(id=f"LG{i+1}",topic="range-tail",query=f"{fn}(c[60s])",series=[S("c",inc)],at=None,rng=rg,note="range query over the last window step; the server evaluates rate-family calls on the AST path (matcher.rs needs_ast)",skip=False,kind="value"))
for id_,fn,ser,rg,n in [("LG5","increase",[1,11,21,31],(30,40,10),"RX3 fixture, range query: one step at t=30"),("LG6","increase",[100,110,120,0,10,20],(50,60,10),"CR1 fixture, range query: one step at t=50"),("LG7","irate",[5,9,3],(20,30,10),"IR2 fixture, range query: one step at t=20")]:
    CASES.append(dict(id=id_,topic="range-tail",query=f"{fn}(c[60s])" if id_!="LG7" else "irate(c[60s])",series=[S("c",ser)],at=None,rng=rg,note=n,skip=False,kind="value"))

for j,(rg,n) in enumerate([((0,35,15),"SA1 fixture through legacy range path (plain selector => Avg over [t,t+step) windows)"),((0,40,20),"SA2 fixture through legacy range path"),((0,40,40),"SA3 fixture through legacy range path")]):
    CASES.append(dict(id=f"SAL{j+1}",topic="legacy-plan-path",query="x",series=[S("x",x5)],at=None,rng=rg,note=n,skip=False,kind="value",legacy="avg"))
# --- experimental functions measured against the oracle with experimental functions enabled
C("XT1","experimental-fn","ts_of_max_over_time(v[60s])",[S("v",[1,5,2,6,3])],at=40,note="ties: the first maximum wins; returns the sample time in seconds")
C("XT2","experimental-fn","ts_of_min_over_time(v[60s])",[S("v",[4,1,2,5,3])],at=40,note="minimum at 10s, distinct from the maximum at 30s, so a max/min mix-up fails")
C("XT3","experimental-fn","ts_of_first_over_time(v[60s])",[S("v",[4,1,2])],at=20)
C("XT4","experimental-fn","ts_of_last_over_time(v[60s])",[S("v",[4,1,2])],at=20)
C("XT5","experimental-fn","start_timestamp(v)",[S("v",[1,2,3])],at=20,note="no start timestamps loaded: nothing to report")
C("XQ1","experimental-fn","histogram_quantiles(b, \"q\", 0.5, 0.9)",[S("b",[2],le="1"),S("b",[4],le="+Inf")],at=0,note="two quantiles, one series each, labelled q")
C("XI1","experimental-fn","info(v)",[S("v",[1,2,3],job="a"),S("target_info",[1,1,1],job="a",k="v")],at=20,note="target_info joins k=\"v\" onto v")
C("FN1","function-gating","holt_winters(g[60s], 0.5, 0.5)",[S("g",[1,2,3,4])],at=30,note="holt_winters was removed upstream")
C("FN2","function-gating","double_exponential_smoothing(g[60s], 0.5, 0.5)",[S("g",[1,2,3,4])],at=30,note="experimental: parse error unless EnableExperimentalFunctions (parser.Options)")
# --- VERIFY functions from compat/promql-parity.yaml (one case per function; edges: NaN, +/-Inf, signed zero, date boundaries)
def EDGE(name, vals):
    return [dict(name=name, labels=dict(e=str(i)), vals=[v], step=10) for i, v in enumerate(vals)]
VF = [
 ("asinh", "asinh(v)", EDGE("v", ["-Inf", "NaN", "+Inf", "-0.0"]), None, "asinh(-Inf)=-Inf, NaN propagates, -0 keeps its sign"),
 ("atan", "atan(v)", EDGE("v", ["-Inf", "+Inf", "NaN", "-0.0"]), None, "atan(+-Inf)=+-pi/2"),
 ("cos", "cos(v)", EDGE("v", ["+Inf", "-Inf", "NaN", "0"]), None, "cos(+-Inf) is NaN, not an error"),
 ("cosh", "cosh(v)", EDGE("v", ["711", "-711", "-Inf", "NaN"]), None, "cosh overflows to +Inf near |x|~710.5"),
 ("days_in_month", "days_in_month(v)", EDGE("v", ["1709251199", "4107542399", "4107542400", "NaN"]), None, "Feb 2024 leap=29, Feb 2100 non-leap century=28, Mar 2100=31; NaN timestamp"),
 ("day_of_month", "day_of_month(v)", EDGE("v", ["951868800", "1709251199", "-1", "NaN"]), None, "2000-03-01=1, 2024-02-29=29, 1969-12-31=31; NaN timestamp"),
 ("day_of_week", "day_of_week(v)", EDGE("v", ["946684800", "-1", "1709251200", "-2208988801"]), None, "Sunday=0: 2000-01-01=6, 1969-12-31=3, 2024-03-01=5, 1899-12-31=0 (pre-1900)"),
 ("day_of_year", "day_of_year(v)", EDGE("v", ["1704067199", "1709251200", "946684800", "4107542399"]), None, "2023-12-31=365, 2024-03-01=61 (leap), 2000-01-01=1, 2100-02-28=59"),
 ("deg", "deg(v)", EDGE("v", ["3.141592653589793", "-Inf", "NaN", "0"]), None, "pi radians = 180 degrees; infinities stay infinite"),
 ("exp", "exp(v)", EDGE("v", ["710", "-Inf", "NaN", "-745.2"]), None, "exp(-Inf)=0, exp(710) overflows to +Inf, denormal near -745"),
 ("floor", "floor(v)", EDGE("v", ["-0.5", "NaN", "-Inf", "2.5"]), None, "floor rounds toward -Inf: -0.5 -> -1"),
 ("hour", "hour(v)", EDGE("v", ["-1", "4107542399", "1709251200", "NaN"]), None, "UTC hour: 1969-12-31 23:59 -> 23; NaN timestamp"),
 ("mad_over_time", "mad_over_time(v[60s])", [dict(name="v", labels=dict(e="0"), vals=[1, 2, 3, 4, 100], step=10), dict(name="v", labels=dict(e="1"), vals=[1, "NaN", 3, 4, 100], step=10)], 40, "experimental: rejected by Prometheus unless experimental functions are enabled; a NaN sample makes the result NaN"),
 ("min_over_time", "min_over_time(v[60s])", [dict(name="v", labels=dict(e="0"), vals=[1, "NaN", 2], step=10), dict(name="v", labels=dict(e="1"), vals=["-Inf", 3, "Inf"], step=10), dict(name="v", labels=dict(e="2"), vals=["NaN", "NaN", "NaN"], step=10)], 20, "NaN is ignored while a number is present; an all-NaN window gives NaN; -Inf is the minimum"),
 ("minute", "minute(v)", EDGE("v", ["1709251260", "1709251199", "-0.5", "NaN"]), None, "2024-03-01 00:01 -> 1; 23:59 -> 59; -0.5 truncates to epoch 0 -> 0; NaN timestamp"),
 ("month", "month(v)", EDGE("v", ["1709251199", "1709251200", "-1", "4107542400"]), None, "Feb=2, Mar=3, 1969-12-31=12, Mar 2100=3"),
 ("pi", "pi() * v", EDGE("v", ["Inf", "NaN", "0", "-1"]), None, "pi() is a scalar; multiplying by Inf, NaN, zero and -1 keeps IEEE semantics"),
 ("present_over_time", "present_over_time(v[60s])", [S("v", ["NaN", None, "Inf"])], 20, "any sample, including NaN or Inf, counts as present"),
 ("rad", "rad(v)", EDGE("v", ["180", "Inf", "NaN", "-0.0"]), None, "180 degrees = pi radians; -0 keeps its sign"),
 ("sin", "sin(v)", EDGE("v", ["Inf", "-Inf", "NaN", "0"]), None, "sin(+-Inf) is NaN"),
 ("sinh", "sinh(v)", EDGE("v", ["711", "-Inf", "NaN", "-0.0"]), None, "sinh overflows to +Inf near 710.5; sinh(-Inf)=-Inf"),
 ("stddev_over_time", "stddev_over_time(v[60s])", [S("v", [2, 4, 4, 4, 5, 5, 7, 9]), dict(name="v", labels=dict(e="1"), vals=[1, 2, "Inf", 4, 5, 6, 7, 8], step=10)], 65, "eval at 65 so both engines see t=10..60 (range window is left-open in Prometheus); Inf in the window makes the deviation NaN"),
 ("stdvar_over_time", "stdvar_over_time(v[60s])", [S("v", [2, 4, 4, 4, 5, 5, 7, 9]), dict(name="v", labels=dict(e="1"), vals=[1, 2, "Inf", 4, 5, 6, 7, 8], step=10)], 65, "eval at 65 so both engines see t=10..60 (range window is left-open in Prometheus); Inf in the window makes the variance NaN"),
 ("tan", "tan(v)", EDGE("v", ["1.5707963267948966", "Inf", "NaN", "-0.0"]), None, "tan(pi/2) is a large finite value; tan(Inf) is NaN"),
 ("tanh", "tanh(v)", EDGE("v", ["Inf", "-Inf", "NaN", "0.5"]), None, "tanh saturates to +-1 at infinity"),
 ("year", "year(v)", EDGE("v", ["-2208988801", "4107542400", "951782400", "NaN"]), None, "1899-12-31 -> 1899; 2100-03-01 -> 2100; 2000-02-29 -> 2000; NaN timestamp"),
]
for fn, q, series, at, note in VF:
    C(f"VF_{fn}", "verify-fn", q, series, at=0 if at is None else at, note=note)
