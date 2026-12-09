"""The small monthly award fetchers in one Scheduler trigger. No key of its own.

The Advanced Scheduler plan on openalex-ingest holds 24 triggers, and each award fetcher had its own. These four each take
minutes on a Standard-1X dyno and run on UTC day 1 (--scheduled), so they share one trigger:
    wellcome_awards              Wellcome Trust grants (one XLSX)
    gates_awards                 Gates Foundation committed grants (one CSV)
    uiuc_research_board_awards   Illinois Campus Research Board (one page per fiscal year, 10 s apart)
    rcn_awards                   Research Council of Norway, Prosjektbanken (~90 pages, 0.5 s apart)
Run: python -m award_monthly (pass --scheduled: each fetcher then runs on UTC day 1 only, as its own trigger did).
Each fetcher runs in its own process, in this order, with its own S3 prefix, guards and log lines; one failing does not stop
the others, and the run exits nonzero naming every fetcher that failed.
"""
import subprocess
import sys

FETCHERS = ("wellcome_awards", "gates_awards", "uiuc_research_board_awards", "rcn_awards")


def main(argv=None, run=subprocess.run):
    args = list(sys.argv[1:] if argv is None else argv)
    failed = []
    for module in FETCHERS:
        print(f"award_monthly: {module} {' '.join(args)}".rstrip(), flush=True)
        if run([sys.executable, "-m", module, *args]).returncode != 0:
            failed.append(module)
    if failed:
        raise SystemExit(f"award_monthly: failed {failed}; the others ran")


if __name__ == "__main__":
    main()
