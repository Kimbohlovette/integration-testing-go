# Temporary: breaks the code on purpose, one way at a time, and checks that
# the test written for that bug fails. Lives on the dev branch only.
import pathlib, subprocess, sys

M = [
  ("stock ignores the caller's deadline", "internal/stock/server.go",
   [("func (s *service) Reserve(ctx context.Context, req *stockv1.ReserveRequest) (*stockv1.ReserveResponse, error) {\n",
     "func (s *service) Reserve(ctx context.Context, req *stockv1.ReserveRequest) (*stockv1.ReserveResponse, error) {\n\tctx = context.Background()\n")],
   "./internal/stock", "TestServerStopsWhenTheCallerGivesUp"),
  ("stock says Internal when the database is down", "internal/stock/server.go",
   [('return status.Errorf(codes.Unavailable, "database unavailable: %v", err)', 'return status.Errorf(codes.Internal, "database unavailable: %v", err)')],
   "./internal/stock", "TestDatabaseDownIsUnavailable"),
  ("stock without the auth interceptor", "internal/stock/server.go",
   [("\t\trequireToken(token),\n", "")],
   "./internal/stock", "TestCallsNeedTheToken"),
  ("consumer acks before the work", "internal/notifications/consumer.go",
   [("func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) error {\n",
     "func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) error {\n\tif err := d.Ack(false); err != nil {\n\t\treturn err\n\t}\n"),
    ("\treturn d.Ack(false)\n}", "\treturn nil\n}")],
   "./internal/notifications", "TestCrashHalfwayTheMessageComesBack"),
  ("consumer without the duplicate check", "internal/notifications/consumer.go",
   [("\tif tag.RowsAffected() == 0 {", "\tif false && tag.RowsAffected() == 0 {")],
   "./internal/notifications", "TestSameEventTwiceSendsOneEmail"),
  ("consumer ignores cancellations", "internal/notifications/consumer.go",
   [("\tif cancelled {", "\tif false && cancelled {")],
   "./internal/notifications", "TestCancelledBeforePlacedSendsNoReceipt"),
  ("consumer rejects unknown fields", "internal/notifications/consumer.go",
   [('\t"context"\n', '\t"bytes"\n\t"context"\n'),
    ("\tif err := json.Unmarshal(body, &e); err != nil {",
     "\tdec := json.NewDecoder(bytes.NewReader(body))\n\tdec.DisallowUnknownFields()\n\tif err := dec.Decode(&e); err != nil {")],
   "./internal/notifications", "TestNewFieldsAndTypesFromANewerProducer"),
  ("webhook checks re-encoded JSON", "internal/payments/webhook.go",
   [("\tif err := Verify(r.Header.Get(SignatureHeader), body, h.Secret, h.now()); err != nil {",
     "\tvar parsed any\n\t_ = json.Unmarshal(body, &parsed)\n\treencoded, _ := json.Marshal(parsed)\n\tif err := Verify(r.Header.Get(SignatureHeader), reencoded, h.Secret, h.now()); err != nil {")],
   "./internal/payments", "TestSignatureIsCheckedOnTheRawBody"),
  ("webhook accepts old signatures", "internal/payments/signature.go",
   [("const MaxAge = 5 * time.Minute", "const MaxAge = 1000 * time.Hour")],
   "./internal/payments", "TestOldSignatureIsRejected"),
  ("payment state can move backwards", "internal/payments/worker.go",
   [("\tif rank[next] <= rank[current] {", "\tif next == current {")],
   "./internal/payments", "TestEventsOutOfOrderEndInTheRightState"),
  ("cleanup without the advisory lock", "internal/cleanup/job.go",
   [("\tif !locked {", "\tif false && !locked {")],
   "./internal/cleanup", "TestOnlyOneCopyRunsAtATime"),
  ("cleanup ignores the order status", "internal/cleanup/job.go",
   [("WHERE status = 'unpaid' AND created_at <= $1", "WHERE created_at <= $1")],
   "./internal/cleanup", "TestRunTwiceGivesTheSameResult"),
  ("orders calls stock with no deadline", "internal/orders/server.go",
   [("\tstockCtx, cancel := context.WithTimeout(ctx, s.cfg.StockTimeout)", "\tstockCtx, cancel := context.WithCancel(ctx)")],
   "./internal/orders", "TestGivesUpWhenStockIsSlow"),
  ("orders ignores the Idempotency-Key", "internal/orders/server.go",
   [('\tid := orderID(userID, r.Header.Get("Idempotency-Key"))', '\tid := orderID(userID, "")')],
   "./internal/orders", "TestSameIdempotencyKeyMakesOneOrder"),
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
        r = subprocess.run(["go", "test", "-count=1", "-run", f"^{test}$", pkg], capture_output=True, text=True)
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
