"""Validate a single R/W pair or run the lecture's voting scenarios."""
import argparse
import sys

from replication import Lab, N, quorum_checks


def validate(read, write):
    checks = quorum_checks(read, write)
    print(f"R={read} W={write} | R+W={read+write} > {N}: {checks['read_write']} | "
          f"W={write} > {N/2}: {checks['write_write']}", flush=True)
    try:
        Lab().configure(read, write, "none", strict=True)
    except ValueError:
        print("[REJECT] Unsafe quorum", flush=True)
        return False
    print("[ACCEPT] Safe quorum", flush=True)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", nargs=2, type=int, metavar=("R", "W"))
    args = parser.parse_args()
    if args.check:
        try:
            return 0 if validate(*args.check) else 1
        except ValueError as error:
            parser.error(str(error))
    for scenario in ("read_heavy", "quorum", "write_heavy", "crash"):
        print(f"\n=== {scenario} ===", flush=True)
        lab = Lab()
        lab.log_stream = sys.stdout
        lab.demo(scenario)
        if not validate(lab.read_quorum, lab.write_quorum):
            return 1
        if not lab.last["overlap"] or lab.last["version"] != lab.version:
            raise RuntimeError("Read did not observe the latest write")
        if scenario == "crash" and (lab.version != 1 or not any(e["kind"] == "BLOCK" for e in lab.logs)):
            raise RuntimeError("Write was not blocked after three failures")
        print("[PASS]", flush=True)
    for pair in ((2, 3), (4, 2), (2, 2)):
        if validate(*pair):
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
