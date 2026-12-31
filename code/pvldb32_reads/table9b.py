"""Recalculate Table 9b from the checked retrieval summaries and compare both displays."""
import csv
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run with assertions enabled")
root = Path(__file__).resolve().parents[2]
out = root / "results/pvldb32_reads"


def rows(file):
    with file.open() as source:
        return list(csv.DictReader(source))


def main():
    for i in range(6):
        with (out / "reads" / str(i) / "statements.csv").open() as source:
            assert "result_bytes" not in csv.DictReader(source).fieldnames
    checks = rows(out / "checks.csv")
    assert [r["GB"] for r in checks] == ["3", "10", "30"]
    assert all(r["calls"] == r["verified"] == "960" and r["matched_parts"] == "True"
               and r["logical_counter_differences"] == "0" for r in checks)

    data = {(r["GB"], r["part"]): r for r in rows(out / "summary.csv")}
    doc = (root / "supplement/SUPPLEMENT.md").read_text().split("## S34. Retrieval costs by log size\n")[1]
    tex = []
    for size in ("3", "10", "30"):
        assert all(data[size, p]["calls"] == "360" for p in ("typ", "msg", "index", "body"))
        values = [data[size, p][k] for k in ("mean_decompressed_MB", "mean_blocks")
                  for p in ("typ", "msg")]
        values.extend(data[size, p]["mean_sql_client_ms"] for p in ("typ", "index", "body"))
        cells = [size] + [f"{float(value):.2f}" for value in values]
        line = "| " + " | ".join(cells) + " |"
        assert line in doc, line
        print(line)
        tex.append(" & ".join(cells) + r" \\")
    assert tex == (root / "paper_pvldb/tables/v32_retrieval.tex").read_text().splitlines()

    times = {r["GB"]: float(r["body_minus_typed_ms"]) for r in rows(out / "contrast.csv")}
    assert round(times["10"], 2) == -4.91 and round(times["30"], 2) == 3.29
    assert [round(float(data["30", p]["mean_compressed_MB"]), 2)
            for p in ("msg", "typ")] == [5.64, 2.24]
    frames = rows(out / "frames.csv")
    assert len(frames) == 9
    assert [(r["GB"], r["table"]) for r in frames if r["kind"] == "Compact"] == [("3", "arr_req")]
    assert all(int(r["largest_frame_B"]) == 16 * 2**20 for r in frames if r["table"] != "arr_req")


if __name__ == "__main__":
    main()
