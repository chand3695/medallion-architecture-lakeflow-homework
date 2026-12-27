"""Banners, diagrams and the SQL-versus-Python comparison used by all three notebooks."""

import html

COLORS = {"bronze": ("#8c5a2b", "#d6a06b"), "silver": ("#4b5563", "#9ca3af"),
          "gold": ("#92400e", "#f59e0b")}


def banner(layer, title, subtitle):
    """A colored header. Plain HTML, so it needs no internet access."""
    dark, light = COLORS[layer]
    return f"""<div style="font-family:sans-serif;padding:22px 28px;border-radius:14px;color:#fff;
      background:linear-gradient(120deg,{dark},{light})">
      <div style="font-size:12px;letter-spacing:3px;opacity:.85">{layer.upper()} LAYER</div>
      <div style="font-size:28px;font-weight:700;margin:4px 0">{html.escape(title)}</div>
      <div style="font-size:15px">{html.escape(subtitle)}</div></div>"""


def mermaid(diagram):
    """Draw a Mermaid diagram. If the script cannot load, the diagram text stays readable."""
    return f"""<pre class="mermaid">{html.escape(diagram)}</pre>
    <script type="module">
      import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs";
      mermaid.initialize({{startOnLoad: false}});
      await mermaid.run();
    </script>"""


def assert_same_rows(python_df, sql_df, label):
    """Fail loudly unless the Python way and the SQL way produced exactly the same rows."""
    sql_df = sql_df.select(*python_df.columns)
    only_python = python_df.exceptAll(sql_df).count()
    only_sql = sql_df.exceptAll(python_df).count()
    assert only_python == only_sql == 0, (
        f"{label}: {only_python} rows only in Python, {only_sql} only in SQL")
    print(f"SAME RESULT in SQL and Python: {label} ({python_df.count()} rows)")
