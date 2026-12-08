"""Apply the flag rules of the credibility note to the collected facts and write its tables.

    uv run --no-project python render.py            # rewrite the marked blocks in the note
    uv run --no-project python render.py --check    # fail if the note differs from the results
    uv run --no-project python render.py --draft    # print what a person still has to judge

Facts come from results/ (written by collect.py). Everything a person decided (a venue, a code link,
a reproduction, a conclusion that rests on a source) is in judgements.json, each with a link.
"""

import datetime
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
CONFIG = json.loads((HERE / "config.json").read_text())
ROOT = (HERE / CONFIG["root"]).resolve()
NOTE = ROOT / CONFIG["note"]
TODAY = datetime.date.fromisoformat(CONFIG["as_of"])
PERMISSIVE = {"MIT", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "PostgreSQL", "Unlicense", "0BSD",
              "BSL-1.0", "Zlib", "MIT-0", "blessing", "UPL-1.0"}
SOFT = ["quiet", "young", "old-release", "one-person", "little-use", "backlog", "closed-source"]
HARD = ["archived", "dormant", "no-licence"]
ORDER = {"weak": 0, "unusable": 0, "caution": 1, "no flag": 2, "solid": 2}


def read(name):
    return json.loads((HERE / "results" / name).read_text())


J = json.loads((HERE / "judgements.json").read_text()) if (HERE / "judgements.json").exists() else {}


def day(text):
    return datetime.date.fromisoformat(text[:10]) if text else None


def age(text):
    return (TODAY - day(text)).days


def short(n):
    if n is None:
        return "?"
    if n >= 1_000_000:
        return "%.1fM" % (n / 1_000_000)
    if n >= 10_000:
        return "%dk" % round(n / 1000)
    if n >= 1_000:
        return "%.1fk" % (n / 1000)
    return str(n)


def packages(key, registries):
    return {k: v for k, v in registries.get(key, {}).items()
            if v.get("status") == 200 and (v.get("link_verified") or v.get("readme_names_package") or key.startswith("crate:"))}


def tag_date(node):
    nodes = node["tags"]["nodes"]
    if not nodes:
        return None
    target = nodes[0]["target"]
    return (target.get("committedDate") or (target.get("tagger") or {}).get("date")
            or (target.get("target") or {}).get("committedDate"))


def project(key, entry, registries):
    out = {"key": key, "repo": entry["repo"], "flags": [], "notes": [], "unmeasured": []}
    pk = packages(key, registries)
    downloads, dependents = {}, {}
    for name, v in pk.items():
        kind = name.split(":")[0]
        value = v.get("downloads_90d") if kind == "crates" else v.get("downloads_month")
        if value is not None:
            downloads[name] = value
        if v.get("dependents") is not None:
            dependents[name] = v["dependents"]
    out.update(downloads=downloads, dependents=dependents, packages=pk)
    first = min((v["first"] for v in pk.values() if v.get("first")), default=None)
    last_pkg = max((v["last"] for v in pk.values() if v.get("last")), default=None)
    g = entry.get("graphql")
    releases = [last_pkg] if last_pkg else []
    if g:
        commit = g["defaultBranchRef"]["target"]
        out.update(created=g["createdAt"][:10], commit=commit["committedDate"][:10], year_commits=commit["year"]["totalCount"],
                   commits=commit["all"]["totalCount"], open=g["openIssues"]["totalCount"],
                   closed=g["closedIssues"]["totalCount"], stars=g["stargazerCount"], moved=g["nameWithOwner"])
        releases += [r["publishedAt"][:10] for r in g["releases"]["nodes"] if r["publishedAt"] and not r["isDraft"]]
        if tag_date(g):
            releases.append(tag_date(g)[:10])
        licence = (g.get("licenseInfo") or {}).get("spdxId")
        if licence in (None, "NOASSERTION"):
            licence = J.get("licences", {}).get(key, {}).get("name") or (
                "unmatched" if entry.get("licence_file", {}).get("found") else None)
        if licence is None:
            licence = next((v["licence"] for v in pk.values() if v.get("licence")), None)
        out["licence"] = licence
        c = entry["contributors"]
        if "error" in c:
            out["unmeasured"].append("contributors")
        else:
            out.update(people=c["people_5_or_more"], top=c["top_share"], truncated=c["truncated"])
            if c["people_5_or_more"] < 3 or (c["top_share"] or 0) >= 0.8:
                out["flags"].append("one-person")
        if g["isArchived"]:
            out["flags"].append("archived")
        if age(out["commit"]) > 365:
            out["flags"].append("dormant")
        elif age(out["commit"]) > 180:
            out["flags"].append("quiet")
        if licence is None:
            out["flags"].append("no-licence")
        elif not all(part.strip() in PERMISSIVE for part in re.split(r" OR | or | and |/", licence)):
            out["notes"].append("licence-terms")
        if g["hasIssuesEnabled"] and out["open"] >= 50 and out["open"] > out["closed"]:
            out["flags"].append("backlog")
        if not g["hasIssuesEnabled"]:
            out["unmeasured"].append("issues")
    else:
        out["licence"] = next((v["licence"] for v in pk.values() if v.get("licence")), None)
        out["unmeasured"] += ["repository"]
    if (g and age(out["created"]) < 365) or (first and age(first) < 365):
        out["flags"].append("young")
    out["first_release"] = first
    out["release"] = max(releases) if releases else None
    if not out["release"] or age(out["release"]) > 365:
        out["flags"].append("old-release")
    if downloads:
        low = all(v < (3000 if k.startswith("crates") else 1000) for k, v in downloads.items())
        if low and max(dependents.values(), default=0) < 10:
            out["flags"].append("little-use")
    else:
        out["unmeasured"].append("use")
    if key in J.get("closed", {}):
        out["flags"].append("closed-source")
        out["notes"].append(J["closed"][key]["note"])
    hard = [f for f in out["flags"] if f in HARD]
    soft = [f for f in out["flags"] if f in SOFT]
    out["flags"] = hard + soft
    out["grade"] = "weak" if hard or len(soft) >= 3 else "caution" if soft else "no flag"
    return out


# Repositories that the notes no longer cite. results/ is a record of earlier fetches and keeps them;
# the note does not show them, and collect.py does not fetch them again (they are no longer linked).
DROPPED = {"kuzudb/kuzu", "vela-engineering/kuzu", "kineviz/bighorn", "predictable-labs/ryugraph"}


def projects():
    github, registries = read("github.json"), read("registries.json")
    out = {k: project(k, v, registries) for k, v in github.items() if "graphql" in v and k.lower() not in DROPPED}
    for key in registries:
        if key.startswith("crate:") and packages(key, registries):
            pk = packages(key, registries)
            first = min(v["first"] for v in pk.values() if v.get("first"))
            entry = project(key, {"repo": key}, registries)
            entry["created"] = first
            out[key] = entry
    return out


REVIEWED_WORDS = re.compile(r"(SIGMOD|VLDB|NeurIPS|NIPS|ICLR|ICML|ACL|OSDI|SOSP|PLDI|OOPSLA|ICCV|SIGIR|ECAI|CIDR|KDD|WWW|ICDE|EDBT|ICSE|BigData|UIST)[^|]{0,6}\d{2,4}", re.I)
LIGHT_WORDS = re.compile(r"workshop|GRADES|demo|poster|tutorial|short paper|extended abstract|student", re.I)


def paper(key, p):
    j = J.get("papers", {}).get(key, {})
    meta, sem = p.get("meta") or {}, p.get("semantic") or {}
    works = (p.get("openalex") or {}).get("works") or []
    title = p.get("title") or sem.get("title") or key
    record = " | ".join(x for x in (meta.get("journal_ref"), meta.get("comment")) if x)
    sources = sorted({s_["name"] for w in works for s_ in w["sources"] if s_.get("name") and s_.get("type") != "repository"})
    s2venue = sem.get("venue") or ""
    auto = bool(sources) or (s2venue not in ("", "arXiv.org", "ArXiv")) or bool(REVIEWED_WORDS.search(record))
    if re.search(r"(?i)submitted to|under review|in submission", record) and not sources:
        auto = False
    venue = j.get("venue") or (sources[0] if sources else None) or s2venue or (record[:70] if auto else None)
    reviewed = j["reviewed"] if "reviewed" in j else auto
    light = j["light"] if "light" in j else bool(LIGHT_WORDS.search(" ".join([venue or "", record, s2venue])))
    cites = [sem.get("citationCount")] + [w.get("cited_by") for w in works]
    cites = [c for c in cites if c is not None]
    when = sem.get("publicationDate") or meta.get("published")
    year = j.get("year") or (int(sem["year"]) if reviewed and sem.get("year") else None) or (int(when[:4]) if when else None)
    out = {"key": key, "title": title, "citations": max(cites) if cites else None, "cites_s2": sem.get("citationCount"),
           "cites_oa": max((w.get("cited_by") or 0 for w in works), default=None), "reviewed": reviewed,
           "venue": venue if reviewed else "preprint", "evidence": {"record": record, "openalex": sources, "semantic": s2venue},
           "code": j.get("code"), "reproduced": j.get("reproduced", []), "light": light, "flags": [], "year": year}
    if any(w.get("retracted") for w in works):
        out["flags"].append("retracted")
    if not reviewed:
        out["flags"].append("preprint")
    if light and reviewed:
        out["flags"].append("light-review")
    if not out["code"]:
        out["flags"].append("no-code")
    if year and year < 2025:
        start = day(when) if when else datetime.date(year, 7, 1)
        full = max(1, (TODAY - start).days // 365)
        if (out["citations"] or 0) < 5 * full:
            out["flags"].append("few-citations")
    if year and year >= 2025:
        out["flags"].append("too-new")
    if not out["reproduced"]:
        out["flags"].append("not-reproduced")
    worry = {"light-review", "no-code", "few-citations", "too-new"} & set(out["flags"])
    if "retracted" in out["flags"]:
        out["grade"] = "unusable"
    elif not reviewed:
        out["grade"] = "caution" if out["reproduced"] else "weak"
    else:
        out["grade"] = "solid" if out["reproduced"] or not worry else "caution"
    return out


def papers():
    return {k: paper(k, v) for k, v in read("papers.json").items()}


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(str(c).replace("|", "/") for c in row) + " |" for row in rows]
    return "\n".join(lines)


def label(p):
    if p["key"].startswith("crate:"):
        name = p["key"].split(":")[1]
        return "[`%s` (package)](https://crates.io/crates/%s)" % (name, name)
    return "[%s](https://github.com/%s)" % (J.get("names", {}).get(p["key"], p["repo"].split("/")[1]), p["repo"])


def code_list(items):
    return ", ".join("`%s`" % i for i in items) or "-"


def block_counts(pr, pa, quotes, web):
    def tally(items, grades):
        return " | ".join(str(sum(v["grade"] == g for v in items.values())) for g in grades)
    lines = ["| sources | weak or unusable | caution | no flag or solid | total |", "|---|---|---|---|---|"]
    lines.append("| projects | %s | %d |" % (tally(pr, ["weak", "caution", "no flag"]), len(pr)))
    lines.append("| papers | %d | %s | %d |" % (sum(v["grade"] in ("weak", "unusable") for v in pa.values()),
                                           tally(pa, ["caution", "solid"]), len(pa)))
    return "\n".join(lines)


def block_flag_counts(pr, pa):
    rows = []
    for flag in HARD + SOFT:
        n = sum(flag in v["flags"] for v in pr.values())
        rows.append(("projects", "`%s`" % flag, n))
    for flag in ["retracted", "preprint", "light-review", "no-code", "few-citations", "too-new", "not-reproduced"]:
        rows.append(("papers", "`%s`" % flag, sum(flag in v["flags"] for v in pa.values())))
    return table(["sources", "flag", "count"], rows)


def block_projects(pr, grade):
    chosen = sorted((p for p in pr.values() if p["grade"] == grade), key=lambda p: p["repo"].lower())
    return table(["project", "flags"], [(label(p), code_list(p["flags"])) for p in chosen])


def block_project_facts(pr):
    rows = []
    for p in sorted(pr.values(), key=lambda p: (ORDER[p["grade"]], p["repo"].lower())):
        people = "%s%s / %s" % (p.get("people", "?"), "+" if p.get("truncated") else "",
                                "%d%%" % round(100 * p["top"]) if p.get("top") is not None else "?")
        use = " / ".join(short(max((v for k, v in p["downloads"].items() if k.startswith(kind)), default=None))
                         if any(k.startswith(kind) for k in p["downloads"]) else "-" for kind in ("pypi", "npm", "crates"))
        deps = " / ".join(short(max((v for k, v in p["dependents"].items() if k.startswith(kind)), default=None))
                          if any(k.startswith(kind) for k in p["dependents"]) else "-" for kind in ("npm", "crates"))
        rows.append((label(p), p["grade"], p.get("created", "?"), p.get("commit", "?"), p.get("release") or "none", people,
                     "%s / %s" % (p.get("open", "?"), p.get("closed", "?")), p.get("licence") or "none", use, deps,
                     short(p.get("stars"))))
    return table(["project", "grade", "created", "last commit", "last release", "people with 5+ commits / top share",
                  "issues open / closed", "licence", "downloads: PyPI month / npm month / crates 90 days",
                  "dependents: npm / crates", "stars"], rows)


def paper_label(p):
    j = J.get("papers", {}).get(p["key"], {})
    url = j.get("url") or ("https://arxiv.org/abs/" + p["key"] if re.match(r"\d{4}\.\d+$", p["key"]) else "")
    return "[%s](%s)" % (j.get("name") or p["title"][:80], url)


def block_papers(pa):
    rows = []
    for p in sorted(pa.values(), key=lambda p: (ORDER[p["grade"]], p["key"])):
        rows.append((paper_label(p), p["grade"], p["venue"] or "?", code_list(f for f in p["flags"] if f != "not-reproduced")))
    return table(["paper", "grade", "venue", "flags besides `not-reproduced`"], rows)


def block_papers_weak(pa):
    rows = [p for p in sorted(pa.values(), key=lambda p: p["key"]) if p["grade"] in ("weak", "unusable")]
    return table(["paper", "flags besides `not-reproduced`"], [(paper_label(p), code_list(f for f in p["flags"] if f != "not-reproduced")) for p in rows])


def block_paper_facts(pa):
    rows = []
    for p in sorted(pa.values(), key=lambda p: (ORDER[p["grade"]], p["key"])):
        code = "[code](%s)" % p["code"] if p["code"] else "not found"
        repro = ", ".join("[%s](%s)" % (r["by"], r["url"]) for r in p["reproduced"]) or "not found"
        ev = p["evidence"]
        venue = "; ".join(x for x in ("record: " + ev["record"][:60] if ev["record"] else "", "OpenAlex: " + ev["openalex"][0][:40]
                                      if ev["openalex"] else "", "Semantic Scholar: " + ev["semantic"][:40] if ev["semantic"] else "") if x) or "none"
        rows.append((paper_label(p), p["year"], "%s / %s" % (short(p["cites_s2"]), short(p["cites_oa"])), venue, code, repro))
    return table(["paper", "year", "citations: Semantic Scholar / OpenAlex", "venue evidence", "code",
                  "reproduced or re-measured by"], rows)


def block_conclusions(pr, pa):
    rows = []
    for c in J.get("conclusions", []):
        parts = []
        for s in c["sources"]:
            if s in pr:
                p = pr[s]
                parts.append("%s: %s (%s)" % (label(p), p["grade"], ", ".join(p["flags"]) or "none"))
            elif s in pa:
                p = pa[s]
                flags = [f for f in p["flags"] if f != "not-reproduced"]
                parts.append("%s: %s (%s)" % (paper_label(p), p["grade"], ", ".join(flags) or "not-reproduced"))
            elif s in J.get("other_sources", {}):
                o = J["other_sources"][s]
                parts.append("[%s](%s): %s" % (o["name"], o["url"], o["flag"]))
            else:
                raise SystemExit("unknown source in a conclusion: " + s)
        rows.append((c["id"], "%s (%s, %s)" % (c["text"], c["where"], c["use"]), "<br>".join(parts) or "the search itself",
                     c["confirm"]))
    return table(["#", "conclusion or recommendation (where, use)", "rests on", "what would confirm it"], rows)


def block_quotes(quotes):
    rows = []
    for q in quotes:
        doc = q["document"].rsplit("/", 1)[-1]
        found = q["found"]
        ref = found["thread"] if found else ", ".join(q["threads"]) or "forum"
        if ref.startswith("http"):
            link = "[linked page](%s)" % ref
        elif ref.startswith("hn:"):
            link = "[forum %s](https://news.ycombinator.com/item?id=%s)" % (ref[3:], ref[3:])
        elif "#" in ref and "," not in ref:
            link = "[%s](https://github.com/%s/issues/%s)" % (ref, *ref.split("#"))
        else:
            link = ref
        info = next((t for t in q.get("thread_info", []) if found and t["thread"] == found["thread"]), None)
        rows.append(("%s:%d" % (doc, q["line"]), "\"%s\"" % q["quote"][:90], link,
                     ("yes, " + found["where"]) if found else J.get("quotes", {}).get("%s:%d" % (doc, q["line"]), "**not found**"),
                     "%s, %s people" % (info["state"], info["people_in_thread"]) if info else "-"))
    return table(["note and line", "quotation", "thread", "text found", "state, people in thread"], rows)


def quote_counts(quotes):
    found = [q for q in quotes if q["found"]]
    threads = {q["found"]["thread"] for q in found}
    return "%d of %d quotations in the notes that cite a thread or forum post were found there, in %d threads." % (
        len(found), len(quotes), len(threads))


def block_web(web):
    groups = {}
    for url, v in web.items():
        domain = url.split("/")[2]
        kind = next((k for k, parts in J.get("web", {}).items() if any(url.startswith("https://" + x) or domain == x for x in parts)),
                    None)
        if kind is None:
            raise SystemExit("web source without a class: " + url)
        groups.setdefault(kind, []).append((domain, v["status"]))
    rows = []
    for kind, items in sorted(groups.items()):
        bad = sum(s != 200 for _, s in items)
        rows.append((kind, len(items), len(items) - bad, ", ".join(sorted({d for d, _ in items}))))
    return table(["class", "pages", "answered 200", "sites"], rows)


def block_web_failed(web):
    rows = [(url, v["status"], J.get("web_failed", {}).get(url, "not checked by hand"))
            for url, v in sorted(web.items()) if v["status"] != 200]
    return table(["page that did not answer the script", "status", "checked by hand"], rows) if rows else "Every page answered."


def block_excluded():
    registries = read("registries.json")
    rows = []
    for key, items in registries.items():
        for name, v in items.items():
            if v.get("status") == 200 and not v.get("link_verified") and not key.startswith("crate:"):
                rows.append((name, key, "counted: the project's README names it in an install line" if v.get("readme_names_package")
                             else "left out: its registry entry does not link back and the README has no install line for it"))
            elif v.get("status") != 200:
                rows.append((name, key, "not on the registry (status %s)" % v.get("status")))
    return table(["package", "project", "treatment"], sorted(rows))


def block_projects_all(pr):
    rows = sorted(pr.values(), key=lambda p: (ORDER[p["grade"]], p["repo"].lower()))
    return table(["project", "grade", "flags"], [(label(p), p["grade"], code_list(p["flags"])) for p in rows])


def block_weakest(pr, pa):
    rows = {}
    for c in J.get("conclusions", []):
        for src in c["sources"]:
            item = pr.get(src) or pa.get(src)
            if item and item["grade"] in ("weak", "unusable"):
                rows.setdefault(src, []).append(c["id"])
    out = []
    for src, ids in sorted(rows.items(), key=lambda kv: -len(kv[1])):
        item = pr.get(src) or pa.get(src)
        flags = [f for f in item["flags"] if f != "not-reproduced"]
        out.append((label(item) if src in pr else paper_label(item), "project" if src in pr else "paper", code_list(flags),
                    ", ".join(ids)))
    return table(["weak source", "kind", "flags", "conclusions that rest on it"], out) if out else "No conclusion rests on a weak source."


def blocks():
    # pages fetched only for a dropped repository (a news item, a forum thread about it) are not shown either
    web = {u: v for u, v in read("web.json").items()
           if "kuzu" not in u.lower() and "kuzu" not in (v.get("title") or "").lower()}
    pr, pa, quotes = projects(), papers(), read("quotes.json")
    return {
        "counts": block_counts(pr, pa, quotes, web), "flag-counts": block_flag_counts(pr, pa),
        "weak-projects": block_projects(pr, "weak"), "caution-projects": block_projects(pr, "caution"),
        "clean-projects": ", ".join(label(p) for p in sorted(pr.values(), key=lambda p: p["repo"].lower())
                                    if p["grade"] == "no flag"),
        "project-facts": block_project_facts(pr), "papers": block_papers(pa), "papers-weak": block_papers_weak(pa), "paper-facts": block_paper_facts(pa),
        "conclusions": block_conclusions(pr, pa), "quotes": block_quotes(quotes), "quote-counts": quote_counts(quotes),
        "weakest": block_weakest(pr, pa), "projects-all": block_projects_all(pr), "packages": block_excluded(), "web": block_web(web), "web-failed": block_web_failed(web),
        "fetched": "Fetched %s." % read("meta.json")["fetched"],
    }


def draft():
    pr = projects()
    for p in sorted(pr.values(), key=lambda p: (ORDER[p["grade"]], p["key"])):
        print(p["grade"][:4], p["key"], ",".join(p["flags"]), "| c", p.get("created"), "k", p.get("commit"), "r", p.get("release"),
              "| ppl", p.get("people"), p.get("top"), "| i", p.get("open"), p.get("closed"), "|", p.get("licence"),
              "| dl", " ".join("%s=%s" % (k.split(":")[0][0], short(v)) for k, v in p["downloads"].items()),
              "dep", " ".join(short(v) for v in p["dependents"].values()), "| *", short(p.get("stars")), "|", ",".join(p["unmeasured"]))
    print("--- unverified package links")
    for key, items in read("registries.json").items():
        for name, v in items.items():
            if v.get("status") != 200 or not v.get("link_verified"):
                print(key, name, v.get("status"), v.get("repository") or v.get("links"), (v.get("summary") or "")[:80])
    print("--- unreadable repositories", [k for k, v in read("github.json").items() if "graphql" not in v])
    raw = read("papers.json")
    for key, p in sorted(papers().items()):
        r = raw[key]
        print("=== ", key, p["title"][:100], "| y", p["year"], "| cites", p["cites_s2"], p["cites_oa"])
        print("  venue:", json.dumps(p["signals"])[:400])
        meta = r.get("meta") or {}
        print("  record code:", meta.get("code_in_record"))
        print("  own code:", [c["link"] for c in r.get("text", {}).get("code", []) if c["own_wording"]][:6], r.get("text", {}).get("kind"))
        if r.get("github_search"):
            print("  gh search:", [t["repo"] for t in r["github_search"].get("top", [])], r["github_search"].get("error", ""))
        c = r.get("citing") or {}
        other = [x for x in c.get("candidates", []) if not x["shared_surname"]]
        if c:
            print("  citing", c.get("status"), c.get("citations_read"), "candidates", len(other), [x["title"][:70] for x in other][:7])
    q = read("quotes.json")
    print("--- quotes", len(q), "not found:", [(x["document"], x["line"], x["quote"][:60], x["threads"], x.get("errors")) for x in q if not x["found"]])
    web = read("web.json")
    print("--- web not 200:", [(u, v["status"]) for u, v in web.items() if v["status"] != 200])


def main():
    if "--draft" in sys.argv:
        return draft()
    text = NOTE.read_text()
    new = text
    for name, body in blocks().items():
        pattern = re.compile(r"(<!-- table:%s -->\n).*?(\n<!-- /table:%s -->)" % (name, name), re.S)
        if pattern.search(new):
            new = pattern.sub(lambda m: m[1] + body + m[2], new)
        elif "table:%s " % name in new:
            raise SystemExit("broken markers for " + name)
    if "--check" in sys.argv:
        if new != text:
            raise SystemExit("the note differs from the results; run render.py")
        print("the note matches the results")
    else:
        NOTE.write_text(new)
        print("written", NOTE)


if __name__ == "__main__":
    main()
