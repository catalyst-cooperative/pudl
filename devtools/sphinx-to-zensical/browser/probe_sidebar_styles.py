import re
import subprocess
from pathlib import Path

src = Path(__file__).resolve().parents[3] / "site/data_dictionaries"
p = src / "_probe.html"
s = (src / "pudl_db.html").read_text()
js = """<script>addEventListener("load",()=>{const n=[...document.querySelectorAll(".md-nav--secondary")];const o=n.map(e=>[e.parentElement.className,!!e.querySelector('[href="#access-methods"]'),e.matches(':has([href="#access-methods"])'),getComputedStyle(e.querySelector(".md-nav__item .md-nav")||e).display,getComputedStyle(e.querySelector(".md-nav__link .md-ellipsis")).whiteSpace]);const r=[...document.styleSheets].map(x=>{try{return [x.href,x.cssRules.length]}catch(e){return [x.href,"err"]}});document.title="PROBE"+JSON.stringify([o,r])})</script>"""
p.write_text(s.replace("</head>", js + "</head>", 1))
out = subprocess.run(
    [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "--headless=new",
        "--disable-gpu",
        "--user-data-dir=/tmp/chrome-probe",
        "--virtual-time-budget=6000",
        "--dump-dom",
        "http://localhost:8765/data_dictionaries/_probe.html",
    ],
    capture_output=True,
    text=True,
    timeout=100,
).stdout
print(re.search(r"<title>(PROBE.*?)</title>", out, re.S).group(1)[:3000])
p.unlink()
