# Temporary: breaks the code on purpose, one way at a time, and checks that
# the test written for that bug fails. Lives on the dev branch only.
import pathlib, subprocess, sys

M = [
  ("cleanup without the advisory lock", "internal/cleanup/job.go",
   [("\tif !locked {", "\tif false && !locked {")],
   "./internal/cleanup", "TestOnlyOneCopyRunsAtATime"),
  ("stock answers the slow call with Internal", "internal/stock/server.go",
   [("func (s *service) Reserve(ctx context.Context, req *stockv1.ReserveRequest) (*stockv1.ReserveResponse, error) {\n",
     "func (s *service) Reserve(ctx context.Context, req *stockv1.ReserveRequest) (*stockv1.ReserveResponse, error) {\n\tif req.GetOrderId() == \"too-slow\" {\n\t\treturn nil, status.Error(codes.Internal, \"boom\")\n\t}\n")],
   "./internal/stock", "TestServerStopsWhenTheCallerGivesUp"),
]

out = open(sys.argv[1], "w")
bad = 0
for name, path, edits, pkg, test in M:
    p = pathlib.Path(path)
    orig = p.read_text()
    s = orig
    for old, new in edits:
        if s.count(old) != 1:
            out.write(f"PATTERN NOT FOUND  {name}: {old[:60]!r}\n"); bad += 1; break
        s = s.replace(old, new)
    else:
        p.write_text(s)
        r = subprocess.run(["go", "test", "-count=1", "-timeout=2m", "-run", f"^{test}$", pkg], capture_output=True, text=True)
        p.write_text(orig)
        lines = [l for l in (r.stdout + r.stderr).splitlines() if "_test.go:" in l or "panic" in l or "build failed" in l or l.startswith("#")]
        verdict = "RED (good)" if r.returncode != 0 else "STILL GREEN (bad)"
        if r.returncode == 0 or any(l.startswith("#") or "build failed" in l for l in lines):
            bad += 1
        out.write(f"{verdict}  {name} -> {test}\n")
        for l in lines[:3]:
            out.write(f"      {l.strip()}\n")
    out.flush()
out.write(f"\nproblems: {bad}\n")
