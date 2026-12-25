import re, subprocess, sys
G, S = "server/session/manager.go", "server/server.go"
src = {p: open(p).read() for p in (G, S)}
M = {
 "control": None,
 "generator read before the options": (S, "func(ctx context.Context) string { return server.genSessionID(ctx) })", "server.genSessionID)"),
 "nil function kept": (S, "if genSessionID != nil {", "if true {"),
 "request context not passed": (S, "return server.genSessionID(ctx) }", "return server.genSessionID(context.Background()) }"),
 "empty ID accepted": (G, 'sessionID != "" && ', ""),
 "low bound off (space accepted)": (G, "r < '!' ||", "r < ' ' ||"),
 "low bound tight (! refused)": (G, "r < '!' ||", "r <= '!' ||"),
 "high bound off (DEL accepted)": (G, "r > '~' }", "r > 0x7f }"),
 "high bound tight (~ refused)": (G, "r > '~' }", "r >= '~' }"),
 "control characters accepted": (G, "r < '!' || r > '~'", "r == ' ' || r > '~'"),
 "open session replaced": (G, "if _, inUse := m.activeSessions.LoadOrStore(sessionID, state); !inUse {\n\t\t\treturn sessionID\n\t\t}", "m.activeSessions.Store(sessionID, state)\n\t\treturn sessionID"),
 "closed ID refused": (G, "isValidSessionID(sessionID) {", "isValidSessionID(sessionID) && !m.IsClosedSession(sessionID) {"),
 "random session not stored": (G, "sessionID := uuid.NewString()\n\tm.activeSessions.Store(sessionID, state)", "sessionID := uuid.NewString()"),
}
ok = True
for name, change in M.items():
    if change:
        p, a, b = change
        assert src[p].count(a) == 1, name
        open(p, "w").write(src[p].replace(a, b))
    r = subprocess.run(["go", "test", "-vet=off", "-count=1", "-run", "TestWithGenSessionIDFunc", "./server"], capture_output=True, text=True)
    for p in src:
        open(p, "w").write(src[p])
    out = r.stdout + r.stderr
    built = "build failed" not in out
    failed = r.returncode != 0
    ok &= built and failed == bool(change)
    print(f"== {name}: {'fails' if failed else 'passes'}{'' if built else ' (DOES NOT BUILD)'}")
    print("\n".join(re.findall(r"^(?:\s*--- FAIL.*|\s+\w+_test\.go.*|.*\.go:\d+:\d+:.*|panic.*)$", out, re.M)[:6]))
sys.exit(not ok)
