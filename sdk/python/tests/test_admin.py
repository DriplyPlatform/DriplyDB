"""Secondary indexes, explain and data import (C ABI minor version 1), and the
packaging checks that matter when the package is installed from a wheel."""

import json
import os
import re
import sqlite3
from pathlib import Path

import pytest

import driply
from driply import _native
from driply._version import pep440


def _repo_version() -> str:
    """[workspace.package] version of the repository's Cargo.toml."""
    cargo = Path(__file__).resolve().parents[3] / "Cargo.toml"
    section = re.search(r"^\[workspace\.package\]\s*$(.*?)(?=^\[|\Z)", cargo.read_text(encoding="utf-8"), re.M | re.S)
    return re.search(r'^version\s*=\s*"([^"]+)"', section.group(1), re.M).group(1)


# --- versions and packaging --------------------------------------------------


def test_abi_minor_and_package_version_match_the_library():
    assert driply.ABI_MINOR == 2
    major, minor = driply.library_abi()
    assert major == driply.ABI_VERSION and minor >= driply.ABI_MINOR
    # The package version is the library's (and the workspace's) version, the Python way.
    assert driply.__version__ == pep440(driply.library_version())
    assert driply.__version__ == pep440(_repo_version())


@pytest.mark.parametrize(
    "cargo, python",
    [("0.2.0", "0.2.0"), ("0.2.0-alpha", "0.2.0a0"), ("1.0.0-beta.3", "1.0.0b3"), ("1.0.0-rc.1", "1.0.0rc1")],
)
def test_cargo_versions_become_python_versions(cargo, python):
    assert pep440(cargo) == python


@pytest.mark.parametrize("bad", ["0.2", "0.2.0-nightly", "0.2.0+build", "v1.0.0"])
def test_a_cargo_version_that_cannot_be_translated_is_refused(bad):
    with pytest.raises(ValueError):
        pep440(bad)


@pytest.mark.skipif(os.environ.get("DRIPLY_EXPECT_BUNDLED") != "1", reason="only when testing an installed wheel")
def test_the_installed_wheel_uses_its_own_bundled_library():
    """Set DRIPLY_EXPECT_BUNDLED=1 when running the tests against a wheel installed in
    a clean virtual environment: the library must be the copy inside the package."""
    assert "DRIPLY_LIBRARY" not in os.environ
    package = Path(driply.__file__).resolve().parent
    assert "site-packages" in str(package).replace("\\", "/"), package
    assert _native.find_library() == package / "_lib" / _native._library_file_name()


# --- secondary indexes ------------------------------------------------------


def _people(db, n=40):
    with db.transaction() as tx:
        for i in range(n):
            tx.put("people", f"p{i:02}", {"age": 20 + i % 10, "name": f"n{i}"})


def test_an_index_is_created_used_checked_and_dropped(db):
    _people(db)
    assert "ordered scan" in db.explain("from people | filter age == $a", {"a": 25})
    db.create_index("people", "by_age", "age")
    assert db.indexes("people") == [driply.IndexInfo("people", "by_age", "age", "ready")]
    assert db.indexes() == db.indexes("people")
    assert db.indexes("nothing_here") == []
    plan = db.explain("from people | filter age == $a", {"a": 25})
    assert "by_age" in plan
    assert db.query("from people | filter age == 25 | count").count == 4

    report = db.verify_indexes()
    assert report.ok and len(report.indexes) == 1
    check = report.indexes[0]
    assert (check.name, check.consistent, check.records, check.entries, check.missing, check.stale) == (
        "by_age", True, 40, 40, 0, 0)

    with pytest.raises(driply.ConflictError):
        db.create_index("people", "again", "age")
    assert db.drop_index("people", "by_age") is True
    assert db.drop_index("people", "by_age") is False
    assert db.indexes() == []


def test_an_index_declared_without_building_is_finished_later(tmp_path):
    path = tmp_path / "a.drip"
    with driply.open(path) as db:
        _people(db, 10)
        db.create_index("people", "by_name", "name", build=False)
        assert db.indexes()[0].state == "building"
    with driply.open(path) as db:
        db.build_index("people", "by_name")
        assert db.indexes()[0].state == "ready"
        assert db.verify_indexes("people").indexes[0].entries == 10


def test_index_reads_and_explain_work_inside_a_transaction(db):
    _people(db, 5)
    db.create_index("people", "by_age", "age")
    with db.transaction() as tx:
        tx.put("people", "new", {"age": 77})
        assert tx.indexes("people")[0].name == "by_age"
        assert tx.verify_indexes("people").indexes[0].entries == 6
        assert "by_age" in tx.explain("from people | filter age == 77")
        tx.abort()
    assert db.verify_indexes().indexes[0].entries == 5


def test_an_encrypted_database_needs_the_explicit_opt_in(tmp_path):
    with driply.open(tmp_path / "secret.drip", key=bytes(range(32))) as db:
        db.put("c", "a", {"email": "a@example.com"})
        with pytest.raises(driply.InvalidInputError, match="reveal_values_in_encrypted_file"):
            db.create_index("c", "by_email", "email")
        with pytest.raises(driply.InvalidInputError):
            db.create_index("c", "by_email", "email", reveal_values_in_encrypted_file=1)  # type: ignore[arg-type]
        assert db.indexes() == []
        db.create_index("c", "by_email", "email", reveal_values_in_encrypted_file=True)
        assert db.indexes()[0].state == "ready"


def test_bad_index_arguments_are_refused(db):
    db.put("c", "a", {"n": 1})
    for args in [("c", "bad name!", "n"), ("c", "by_id", "id"), (1, "i", "n"), ("c", None, "n")]:
        with pytest.raises(driply.InvalidInputError):
            db.create_index(*args)
    with pytest.raises(driply.InvalidInputError):
        db.build_index("c", "no_such_index")
    with pytest.raises(driply.InvalidInputError):
        db.explain("from c | nonsense")
    db.close()
    with pytest.raises(driply.InvalidInputError):
        db.indexes()


# --- import -----------------------------------------------------------------


def test_json_lines_import_with_progress_and_verification(db, tmp_path):
    source = tmp_path / "rows.jsonl"
    source.write_text("".join(json.dumps({"id": f"r{i:02}", "n": i}) + "\n" for i in range(25)), encoding="utf-8")
    seen = []
    report = db.import_file(source, "rows", batch_rows=10, progress=seen.append)
    assert (report.status, report.inserted, report.batches, report.rejected) == ("complete", 25, 3, 0)
    assert report.verified and report.verification["source_rows"] == 25
    assert [p.inserted for p in seen] == [10, 20, 25]
    assert isinstance(seen[0], driply.ImportProgress)
    assert db.get("rows", "r07").value == {"id": "r07", "n": 7}
    assert db.import_file(source, "rows", batch_rows=10).status == "already_complete"


def test_csv_import_types_delimiter_and_rejected_rows(db, tmp_path):
    source = tmp_path / "people.csv"
    source.write_text("key;age;tags\na;36;[1]\nb;old;[]\nc;NA;[2,3]\n", encoding="utf-8")
    report = db.import_file(
        source, "people", id="field:key", delimiter=";", null_token="NA", types={"age": "int", "tags": "json"},
        max_errors=1,
    )
    assert (report.inserted, report.rejected) == (2, 1)
    # Rows count from the first data row (the header line is not a row).
    assert report.rejects == [driply.RejectedRow(2, report.rejects[0].byte_offset, report.rejects[0].reason)]
    assert "whole number" in report.rejects[0].reason
    assert db.get("people", "a").value == {"key": "a", "age": 36, "tags": [1]}
    assert db.get("people", "c").value["age"] is None
    assert {c["name"]: c["type"] for c in report.columns}["age"] == "int"


def test_a_failed_import_carries_its_report_and_resumes(db, tmp_path):
    source = tmp_path / "in.csv"
    rows = ["id,age"] + [f"k{i:02},{'old' if i == 22 else i}" for i in range(30)]
    source.write_text("\n".join(rows) + "\n", encoding="utf-8")
    with pytest.raises(driply.InvalidInputError) as caught:
        db.import_file(source, "c", batch_rows=10, types={"age": "int"})
    report = caught.value.report
    assert isinstance(report, driply.ImportReport)
    assert (report.status, report.inserted, report.rejects[0].row) == ("failed", 20, 23)
    assert db.get("c", "k19") is not None and db.get("c", "k20") is None

    # The same job continues after the last committed batch: no duplicates.
    report = db.import_file(source, "c", batch_rows=10, types={"age": "int"}, max_errors=5)
    assert (report.resumed_after_row, report.inserted, report.rejected) == (20, 29, 1)
    assert report.verified
    # Starting over finds the rows already there.
    report = db.import_file(source, "c", batch_rows=10, types={"age": "int"}, max_errors=5, restart=True,
                            conflict="skip")
    assert (report.inserted, report.skipped, report.resumed_after_row) == (0, 29, None)


def test_a_dry_run_writes_nothing(db, tmp_path):
    source = tmp_path / "in.json"
    source.write_text(json.dumps([{"id": "a"}, {"id": "b"}, {"id": "c"}]), encoding="utf-8")
    db.put("c", "b", 0)
    report = db.import_dry_run(source, "c")
    assert (report.status, report.conflicts, len(report.would_fail)) == ("dry_run", 1, 1)
    assert db.get("c", "a") is None
    assert db.import_dry_run(source, "c", conflict="skip").would_fail == []


def test_an_exception_in_the_progress_callback_is_raised_after_the_import(db, tmp_path):
    source = tmp_path / "rows.jsonl"
    source.write_text("".join(json.dumps({"id": f"r{i}"}) + "\n" for i in range(5)), encoding="utf-8")

    def explode(progress):
        raise RuntimeError(f"callback saw {progress.inserted}")

    with pytest.raises(RuntimeError, match="callback saw 2"):
        db.import_file(source, "rows", batch_rows=2, progress=explode)
    # The import itself was not stopped (it cannot be from the callback).
    assert len(db.scan("rows")) == 5


def test_bad_import_arguments_are_refused(db, tmp_path):
    source = tmp_path / "rows.jsonl"
    source.write_text('{"id":"a"}\n', encoding="utf-8")
    with pytest.raises(driply.InvalidInputError):
        db.import_file(source, "c", format="xml")
    with pytest.raises(driply.InvalidInputError):
        db.import_file(source, "c", conflict="maybe")
    with pytest.raises(driply.InvalidInputError):
        db.import_file(source, "bad name!")
    with pytest.raises(driply.InvalidInputError):
        db.import_file(source, 5)  # type: ignore[arg-type]
    with pytest.raises(driply.InvalidInputError):
        db.import_file(source, "c", delimiter=";;")
    with pytest.raises(driply.DriplyError) as caught:
        db.import_file(tmp_path / "absent.jsonl", "c")
    assert not isinstance(caught.value, driply.InternalError)
    assert db.scan("c") == []


def _has_sqlite(tmp_path) -> bool:
    try:
        driply.open(tmp_path / "probe.drip", backend="sqlite").close()
        return True
    except driply.InvalidInputError:
        return False


def test_sqlite_table_import_when_the_library_has_sqlite(db, tmp_path):
    if not _has_sqlite(tmp_path):
        pytest.skip("this library was built without the sqlite feature")
    source = tmp_path / "shop.sqlite"
    with sqlite3.connect(source) as con:
        con.execute("create table items (sku text primary key, price real, qty integer)")
        con.executemany("insert into items values (?, ?, ?)", [("a1", 1.5, 3), ("b2", 20.0, None)])
    con.close()
    report = db.import_file(source, "items", table="items")
    assert (report.inserted, report.table) == (2, "items")
    assert db.get("items", "a1").value == {"sku": "a1", "price": 1.5, "qty": 3}
