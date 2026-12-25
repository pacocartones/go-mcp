import re, subprocess, sys
P = "protocol/schema_generate.go"
src = open(P).read()
M = {
 "control": None,
 "enum and default read by the field's own kind": ("kind := valueType.Kind()", "kind := field.Type.Kind()"),
 "only one pointer followed": ("for t.Kind() == reflect.Ptr {\n\t\tt = t.Elem()", "if t.Kind() == reflect.Ptr {\n\t\tt = t.Elem()"),
 "unreadable pointer default is an error": ("if parseErr != nil && field.Type.Kind() != reflect.Ptr {", "if parseErr != nil {"),
 "unreadable default of a value field kept": ("if parseErr != nil && field.Type.Kind() != reflect.Ptr {", "if false {"),
 "unreadable pointer default dropped": ("if defaultValue != \"\" && item.Default == nil {", "if false {"),
 "nan and inf of a pointer accepted": ("if err == nil && fieldType.Kind() == reflect.Ptr && (", "if false && ("),
 "only nan refused": ("|| math.IsInf(f, 0)", "|| false"),
 "only inf refused": ("math.IsNaN(f) ||", "false ||"),
 "one pointer followed for text types": ("if isTextValue(valueType) {", "if field.Type.Kind() == reflect.Ptr && isTextValue(field.Type.Elem()) || isTextValue(field.Type) {"),
 "default of a ,string pointer not quoted": ("if item.Default == nil {\n\t\treturn nil", "if _, isText := item.Default.(string); item.Default == nil || !isText {\n\t\treturn nil"),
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
