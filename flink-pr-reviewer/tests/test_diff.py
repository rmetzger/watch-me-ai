from flink_reviewer.review.diff import excerpt, parse_diff, render_numbered

DIFF = """\
diff --git a/src/A.java b/src/A.java
index 111..222 100644
--- a/src/A.java
+++ b/src/A.java
@@ -10,4 +10,5 @@ class A {
     int a;
-    int b;
+    long b;
+    long c;
     int d;
 }
diff --git a/src/New.java b/src/New.java
new file mode 100644
--- /dev/null
+++ b/src/New.java
@@ -0,0 +1,2 @@
+class New {
+}
diff --git a/old/Name.java b/new/Name.java
similarity index 90%
rename from old/Name.java
rename to new/Name.java
--- a/old/Name.java
+++ b/new/Name.java
@@ -1,2 +1,2 @@
-class Name {}
+class Name { }
 // end
"""


def test_parse_paths_and_line_numbers() -> None:
    files = parse_diff(DIFF)

    assert [f.path for f in files] == ["src/A.java", "src/New.java", "new/Name.java"]
    a = files[0]
    assert a.anchors == {
        ("RIGHT", 10),
        ("LEFT", 11),
        ("RIGHT", 11),
        ("RIGHT", 12),
        ("RIGHT", 13),
        ("RIGHT", 14),
    }
    assert a.changed_lines == 3
    assert files[1].old_path is None
    assert files[2].old_path == "old/Name.java"


def test_render_numbered_marks_sides() -> None:
    text = render_numbered(parse_diff(DIFF))

    assert "=== src/A.java (modified)" in text
    assert "L11     -     int b;" in text
    assert "R11     +     long b;" in text
    assert "=== src/New.java (added)" in text
    assert "=== new/Name.java (renamed from old/Name.java)" in text


def test_excerpt_around_anchor() -> None:
    files = parse_diff(DIFF)

    assert (
        excerpt(files, "src/A.java", "RIGHT", 12, radius=1)
        == "+    long b;\n+    long c;\n     int d;"
    )
    assert excerpt(files, "src/A.java", "LEFT", 11, radius=0) == "-    int b;"
    assert excerpt(files, "src/A.java", "RIGHT", 99) == ""
