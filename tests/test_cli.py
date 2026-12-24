"""The CSV bridge produces a snapshot another invocation can query."""

from tsdb.__main__ import main


def test_csv_import_round_trips_multiple_interleaved_series(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    incoming.write_text(
        'series,timestamp,value\n"cpu,system",-2,-0.0\nmem,10,5.0\n"cpu,system",0,1.25\n', encoding="utf-8"
    )
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    assert main(["query", str(target), "cpu,system", "-2", "0"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "-2,-0.0", "0,1.25"]
    assert main(["query", str(target), "mem", "-2", "0"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value"]


def test_invalid_csv_does_not_replace_the_prior_snapshot(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    target = tmp_path / "metrics.sqlite"
    incoming.write_text("series,timestamp,value\ncpu,1,42.0\n", encoding="utf-8")
    assert main(["import", str(incoming), str(target)]) == 0
    saved = target.read_bytes()
    incoming.write_text("series,timestamp,value\ncpu,1,5.0\ncpu,1,6.0\n", encoding="utf-8")
    assert main(["import", str(incoming), str(target)]) == 2
    assert "line 3" in capsys.readouterr().err
    assert target.read_bytes() == saved


def test_import_rejects_aliased_input_and_query_reports_unknown_series(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,42.0\n", encoding="utf-8")
    alias = tmp_path / "alias.sqlite"
    alias.hardlink_to(incoming)
    assert main(["import", str(incoming), str(alias)]) == 2
    assert "cannot overwrite its CSV input" in capsys.readouterr().err
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    assert main(["query", str(target), "unknown", "0", "1"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "unknown series" in captured.err
