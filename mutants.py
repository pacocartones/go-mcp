import re, subprocess, sys
G, S = "server/session/manager.go", "server/server.go"
src = {p: open(p).read() for p in (G, S)}
M = {
 "control": None,
 "generator read before the options": (S, "server.sessionDetection, server.newSessionID)", "server.sessionDetection, server.genSessionID)"),
 "panic not recovered": (S, "string {\n\tdefer pkg.Recover()\n\n\treturn server.genSessionID", "string {\n\treturn server.genSessionID"),
 "request context not passed": (S, "return server.genSessionID(ctx)", "return server.genSessionID(context.Background())"),
 "empty ID accepted": (G, 'sessionID != "" && ', ""),
 "low bound off (space accepted)": (G, "r < '!' ||", "r < ' ' ||"),
 "low bound tight (! refused)": (G, "r < '!' ||", "r <= '!' ||"),
 "high bound off (DEL accepted)": (G, "r > '~' }", "r > 0x7f }"),
 "high bound tight (~ refused)": (G, "r > '~' }", "r >= '~' }"),
 "control characters accepted": (G, "r < '!' || r > '~'", "r == ' ' || r > '~'"),
 "used ID accepted": (G, "usable = !used", "usable = !used || true"),
 "closed ID accepted": (G, "usable = !used", "usable = !used || !m.IsActiveSession(sessionID)"),
 "invalid ID remembered": (G, "\tusable := isValidSessionID(sessionID)\n", "\tusable := isValidSessionID(sessionID)\n\tif !usable {\n\t\tm.sessionIDs.Store(sessionID, struct{}{})\n\t}\n"),
 "random ID not remembered": (G, "\t\tm.sessionIDs.Store(sessionID, struct{}{})\n", ""),
 "open session known as closed": (G, "return has && !m.IsActiveSession(sessionID)", "return has"),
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
