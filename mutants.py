import re, subprocess, sys
P = "protocol/schema_generate.go"
src = open(P).read()
M = {
 "control": None,
 "enum and default read by the field's own kind": ("kind := valueType.Kind()", "kind := field.Type.Kind()"),
 "only one pointer followed": ("for t.Kind() == reflect.Ptr {\n\t\tt = t.Elem()", "if t.Kind() == reflect.Ptr {\n\t\tt = t.Elem()"),
 "unreadable pointer default is an error": ("err != nil || jsonErr != nil {", "err == nil && jsonErr != nil {"),
 "nan default kept as a number": ("err != nil || jsonErr != nil {", "err != nil && jsonErr == nil {"),
 "unreadable default of a value field kept": ("if field.Type.Kind() == reflect.Ptr {\n\t\t\t\t// a pointer's", "if true {\n\t\t\t\t// a pointer's"),
 "default of a ,string pointer not quoted": ("if item.Default == nil {", "if _, isText := item.Default.(string); item.Default == nil || !isText {"),
}
ok = True
for name, change in M.items():
    text = src
    if change:
        assert src.count(change[0]) == 1, name
        text = src.replace(*change)
    open(P, "w").write(text)
    r = subprocess.run(["go", "test", "-count=1", "./protocol"], capture_output=True, text=True)
    out = r.stdout + r.stderr
    built = "build failed" not in out
    failed = r.returncode != 0
    ok &= built and failed == bool(change)
    print(f"== {name}: {'fails' if failed else 'passes'}{'' if built else ' (DOES NOT BUILD)'}")
    print("\n".join(re.findall(r"^(?:\s*--- FAIL.*|\s+\w+_test\.go.*|.*\.go:\d+:\d+:.*)$", out, re.M)[:8]))
open(P, "w").write(src)
sys.exit(not ok)
