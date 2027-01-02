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


def test_series_lists_snapshot_names_counts_and_bounds_as_csv(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    target = tmp_path / "metrics.sqlite"
    incoming.write_text('series,timestamp,value\nmemory,14,2\n"cpu,total",-5,1\n"cpu,total",5,3\n', encoding="utf-8")
    assert main(["import", str(incoming), str(target), "--chunk-samples", "2"]) == 0
    assert main(["series", str(target)]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "series,samples,chunks,first_timestamp,last_timestamp",
        '"cpu,total",2,1,-5,5',
        "memory,1,1,14,14",
    ]


def test_append_merges_csv_into_existing_snapshot_only_if_all_rows_are_valid(tmp_path, capsys):
    incoming = tmp_path / "incoming.csv"
    target = tmp_path / "metrics.sqlite"
    incoming.write_text("series,timestamp,value\ncpu,1,42.0\n", encoding="utf-8")
    assert main(["append", str(incoming), str(target)]) == 2
    assert not target.exists()
    assert main(["import", str(incoming), str(target)]) == 0
    incoming.write_text("series,timestamp,value\ncpu,2,5.0\nmem,1,6.0\n", encoding="utf-8")
    assert main(["append", str(incoming), str(target)]) == 0
    assert main(["query", str(target), "cpu", "1", "2"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "1,42.0", "2,5.0"]
    before = target.read_bytes()
    incoming.write_text("series,timestamp,value\nmem,2,8.0\ncpu,2,9.0\n", encoding="utf-8")
    assert main(["append", str(incoming), str(target)]) == 2
    assert "line 3" in capsys.readouterr().err
    assert target.read_bytes() == before


def test_compact_reports_the_chunk_and_size_change(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\n" + "".join(f"cpu,{i},{i}.5\n" for i in range(12)), encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target), "--chunk-samples", "4"]) == 0
    capsys.readouterr()
    assert main(["compact", str(target), "--chunk-samples", "16"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "series,samples,chunks_before,chunks_after,bytes_before,bytes_after"
    assert out[1].split(",")[:4] == ["1", "12", "3", "1"]
    assert main(["query", str(target), "cpu", "0", "11"]) == 0
    assert capsys.readouterr().out.splitlines()[1] == "0,0.5"


def test_verify_exits_clean_on_a_healthy_snapshot_and_one_on_a_damaged_one(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\ncpu,3,3.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target)]) == 0
    capsys.readouterr()
    assert main(["verify", str(target)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "series,chunks,samples,problems"
    assert out[1] == "1,1,3,0"
    import sqlite3

    with sqlite3.connect(target) as db:
        db.execute("UPDATE chunks SET payload = 'not a BLOB'")
    assert main(["verify", str(target)]) == 1
    captured = capsys.readouterr()
    assert captured.out.splitlines()[1] == "1,1,0,1"
    assert "problem: cpu at 1:" in captured.err


def test_drop_removes_one_series_and_refuses_an_unknown_one(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\nmem,1,9.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target)]) == 0
    capsys.readouterr()
    assert main(["drop", str(target), "cpu"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == ["series,chunks_removed", "cpu,1"]
    assert main(["series", str(target)]) == 0
    assert capsys.readouterr().out.splitlines()[1].startswith("mem,")
    assert main(["drop", str(target), "cpu"]) == 2
    assert "unknown series" in capsys.readouterr().err


def test_query_summarizes_a_window_into_buckets_when_asked(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\n" + "".join(f"cpu,{i},{i * 2}.0\n" for i in range(10)), encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target)]) == 0
    capsys.readouterr()
    assert main(["query", str(target), "cpu", "0", "9", "--step", "5", "--agg", "mean"]) == 0
    assert capsys.readouterr().out.splitlines() == ["bucket,value", "0,4.0", "5,14.0"]
    assert main(["query", str(target), "cpu", "0", "9", "--step", "5", "--agg", "max"]) == 0
    assert capsys.readouterr().out.splitlines() == ["bucket,value", "0,8.0", "5,18.0"]
    assert main(["query", str(target), "cpu", "0", "9", "--step", "5", "--agg", "median"]) == 2
    assert "unknown aggregation" in capsys.readouterr().err
    assert main(["query", str(target), "cpu", "0", "9"]) == 0
    assert capsys.readouterr().out.splitlines()[0] == "timestamp,value"


def test_tail_prints_the_newest_samples(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\n" + "".join(f"cpu,{i},{i}.0\n" for i in range(6)), encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target), "--chunk-samples", "2"]) == 0
    capsys.readouterr()
    assert main(["tail", str(target), "cpu", "-n", "2"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "4,4.0", "5,5.0"]
    assert main(["tail", str(target), "cpu"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "5,5.0"]
    assert main(["tail", str(target), "missing"]) == 2
    assert "unknown series" in capsys.readouterr().err


def test_stats_prints_bits_per_sample_for_each_series(tmp_path, capsys):
    source = tmp_path / "incoming.csv"
    source.write_text("series,timestamp,value\n" + "".join(f"flat,{i},1.0\n" for i in range(8)), encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(source), str(target), "--chunk-samples", "4"]) == 0
    capsys.readouterr()
    assert main(["stats", str(target)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "series,samples,chunks,payload_bytes,bits_per_sample,file_bytes"
    fields = lines[1].split(",")
    assert fields[:3] == ["flat", "8", "2"]
    assert float(fields[4]) > 0


def test_expire_reports_what_it_dropped_and_the_snapshot_shrinks(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    rows = "".join(f"cpu,{timestamp},{timestamp}.0\n" for timestamp in range(16))
    incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target), "--chunk-samples", "4"]) == 0
    capsys.readouterr()

    assert main(["expire", str(target), "6"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "series,chunks_removed,chunks_rewritten,chunks_decoded,samples_removed,dry_run",
        "1,1,1,1,6,0",
    ]
    assert main(["query", str(target), "cpu", "0", "15"]) == 0
    assert capsys.readouterr().out.splitlines()[1] == "6,6.0"
    assert main(["expire", str(target), "6", "--series", "disk"]) == 2
    assert "unknown series" in capsys.readouterr().err


def test_rollup_reports_both_sides_and_the_copy_answers_the_same_window(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    rows = "".join(f"cpu,{timestamp},{timestamp}.0\n" for timestamp in range(12))
    incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
    source = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(source), "--chunk-samples", "4"]) == 0
    capsys.readouterr()

    assert main(["rollup", str(source), str(tmp_path / "hourly.sqlite"), "--step", "4", "--agg", "max"]) == 0
    header, counts = capsys.readouterr().out.splitlines()
    assert header == "series,samples_before,samples_after,bytes_before,bytes_after,align"
    assert counts.startswith("1,12,3,")
    assert main(["query", str(tmp_path / "hourly.sqlite"), "cpu", "0", "11"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "0,3.0", "4,7.0", "8,11.0"]


def test_merge_combines_two_snapshots_from_the_command_line(tmp_path, capsys):
    for name, rows in (("a", "cpu,0,0.0\ncpu,2,2.0\n"), ("b", "cpu,1,1.0\ncpu,3,3.0\n")):
        incoming = tmp_path / f"{name}.csv"
        incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
        assert main(["import", str(incoming), str(tmp_path / f"{name}.sqlite"), "--chunk-samples", "2"]) == 0
    capsys.readouterr()

    assert main(["merge", str(tmp_path / "both.sqlite"), str(tmp_path / "a.sqlite"), str(tmp_path / "b.sqlite")]) == 0
    header, counts = capsys.readouterr().out.splitlines()
    assert header == "series,samples_in,samples_out,bytes_in,bytes_after"
    assert counts.split(",")[:3] == ["1", "4", "4"]
    assert main(["query", str(tmp_path / "both.sqlite"), "cpu", "0", "3"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "0,0.0", "1,1.0", "2,2.0", "3,3.0"]


def test_rollup_can_put_its_buckets_on_epoch_multiples(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    rows = "".join(f"cpu,{timestamp},{timestamp}.0\n" for timestamp in range(103, 113))
    incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
    source = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(source), "--chunk-samples", "4"]) == 0
    capsys.readouterr()

    assert main(["rollup", str(source), str(tmp_path / "epoch.sqlite"), "--step", "10", "--align", "epoch"]) == 0
    capsys.readouterr()
    assert main(["query", str(tmp_path / "epoch.sqlite"), "cpu", "0", "999"]) == 0
    assert [line.split(",")[0] for line in capsys.readouterr().out.splitlines()[1:]] == ["100", "110"]


def test_tail_with_a_count_of_zero_prints_only_the_header(tmp_path, capsys):
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    capsys.readouterr()

    assert main(["tail", str(target), "cpu", "-n", "0"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value"]


def test_append_can_sort_a_batch_that_arrived_out_of_order(tmp_path, capsys):
    """A collector that writes its rows as they finish produces a file in completion order, not timestamp order; that
    batch is still a batch, and asking to sort it is cheaper than sorting the file by hand."""
    first = tmp_path / "first.csv"
    first.write_text("series,timestamp,value\ncpu,1,1.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(first), str(target)]) == 0

    late = tmp_path / "late.csv"
    late.write_text("series,timestamp,value\ncpu,5,5.0\ncpu,3,3.0\ncpu,4,4.0\n", encoding="utf-8")
    assert main(["append", str(late), str(target)]) == 2
    assert "strictly increasing" in capsys.readouterr().err

    assert main(["append", str(late), str(target), "--sort"]) == 0
    assert main(["query", str(target), "cpu", "0", "9"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "1,1.0", "3,3.0", "4,4.0", "5,5.0"]


def test_expire_can_report_what_it_would_remove_and_leave_the_file_alone(tmp_path, capsys):
    """`expire` is the one command here that destroys samples; an operator needs to see the count before committing."""
    incoming = tmp_path / "metrics.csv"
    rows = "".join(f"cpu,{timestamp},{timestamp}.0\n" for timestamp in range(16))
    incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target), "--chunk-samples", "4"]) == 0
    before = target.read_bytes()
    capsys.readouterr()

    assert main(["expire", str(target), "6", "--dry-run"]) == 0
    header, counts = capsys.readouterr().out.splitlines()
    assert header == "series,chunks_removed,chunks_rewritten,chunks_decoded,samples_removed,dry_run"
    assert counts == "1,1,1,1,6,1"
    assert target.read_bytes() == before

    assert main(["expire", str(target), "6"]) == 0
    assert target.read_bytes() != before


def test_settings_prints_the_chunk_size_and_span_the_snapshot_was_written_with(tmp_path, capsys):
    """`compact` re-encodes to the stored chunk size, so the stored size is the first thing a reader needs and nothing
    printed it."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\n", encoding="utf-8")
    plain = tmp_path / "plain.sqlite"
    spanned = tmp_path / "spanned.sqlite"
    assert main(["import", str(incoming), str(plain), "--chunk-samples", "64"]) == 0
    assert main(["import", str(incoming), str(spanned), "--chunk-samples", "64", "--max-span", "600"]) == 0
    capsys.readouterr()

    assert main(["settings", str(plain)]) == 0
    assert capsys.readouterr().out.splitlines() == ["chunk_samples,max_span", "64,"]
    assert main(["settings", str(spanned)]) == 0
    assert capsys.readouterr().out.splitlines() == ["chunk_samples,max_span", "64,600"]


def test_stats_can_add_a_total_row_for_the_whole_snapshot(tmp_path, capsys):
    """Each series' bits per sample is the codec's number; the question a capacity plan asks is about the file."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\nmem,1,2.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    capsys.readouterr()

    assert main(["stats", str(target), "--total"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "series,samples,chunks,payload_bytes,bits_per_sample,file_bytes"
    total = lines[-1].split(",")
    assert total[0] == "total"
    per_series = [line.split(",") for line in lines[1:-1]]
    assert int(total[1]) == sum(int(row[1]) for row in per_series)
    assert int(total[3]) == sum(int(row[3]) for row in per_series)


def test_merge_reports_what_the_sources_cost_as_well_as_what_came_out(tmp_path, capsys):
    """A merge that only reports the output leaves the operator guessing whether combining the shards saved anything."""
    for name, rows in (("a", "cpu,0,0.0\ncpu,2,2.0\n"), ("b", "cpu,1,1.0\ncpu,3,3.0\n")):
        incoming = tmp_path / f"{name}.csv"
        incoming.write_text("series,timestamp,value\n" + rows, encoding="utf-8")
        assert main(["import", str(incoming), str(tmp_path / f"{name}.sqlite"), "--chunk-samples", "2"]) == 0
    capsys.readouterr()

    assert main(["merge", str(tmp_path / "both.sqlite"), str(tmp_path / "a.sqlite"), str(tmp_path / "b.sqlite")]) == 0
    header, counts = capsys.readouterr().out.splitlines()
    assert header == "series,samples_in,samples_out,bytes_in,bytes_after"
    fields = counts.split(",")
    assert int(fields[3]) == sum((tmp_path / f"{name}.sqlite").stat().st_size for name in ("a", "b"))
    assert int(fields[4]) == (tmp_path / "both.sqlite").stat().st_size


def test_the_rollup_report_says_which_grid_the_buckets_are_on(tmp_path, capsys):
    """Two rollups of the same source on different grids are not comparable, and the report said nothing about
    which grid it wrote."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,103,1.0\ncpu,104,2.0\n", encoding="utf-8")
    source = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(source)]) == 0
    capsys.readouterr()

    assert main(["rollup", str(source), str(tmp_path / "epoch.sqlite"), "--step", "10", "--align", "epoch"]) == 0
    header, counts = capsys.readouterr().out.splitlines()
    assert header == "series,samples_before,samples_after,bytes_before,bytes_after,align"
    assert counts.split(",")[-1] == "epoch"


def test_the_expire_report_says_whether_it_was_a_dry_run(tmp_path, capsys):
    """The dry run and the real run printed the same five columns, so a report pasted into a ticket did not say whether
    anything was deleted."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\ncpu,3,3.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    capsys.readouterr()

    assert main(["expire", str(target), "3", "--dry-run"]) == 0
    header, dry = capsys.readouterr().out.splitlines()
    assert header.endswith(",dry_run")
    assert dry.endswith(",1")

    assert main(["expire", str(target), "3"]) == 0
    header, real = capsys.readouterr().out.splitlines()
    assert header.endswith(",dry_run")
    assert real.endswith(",0")


def test_a_csv_saved_with_a_byte_order_mark_imports(tmp_path, capsys):
    """Spreadsheet exports and Windows editors put an invisible byte-order mark in front of the first header cell, so
    the header check failed on a file that reads as correct in any editor."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\n", encoding="utf-8-sig")
    target = tmp_path / "metrics.sqlite"

    assert main(["import", str(incoming), str(target)]) == 0
    capsys.readouterr()
    assert main(["query", str(target), "cpu", "0", "5"]) == 0
    assert capsys.readouterr().out.splitlines() == ["timestamp,value", "1,1.0", "2,2.0"]


def test_verify_reports_settings_it_cannot_use(tmp_path, capsys):
    """The settings row decides the chunk size every later write uses; a snapshot whose row is unusable passed verify,
    which reads the chunks and never the row that governs them."""
    import sqlite3

    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    with sqlite3.connect(target) as db:
        db.execute("UPDATE settings SET chunk_samples = 0")
    capsys.readouterr()

    assert main(["verify", str(target)]) == 1
    assert "chunk_samples" in capsys.readouterr().err


def test_the_total_row_says_what_the_snapshot_costs_on_disk(tmp_path, capsys):
    """The question this tool exists to answer is what a year of samples costs to keep, and the payload bytes are the
    codec's own number, not the file a deployment has to pay for."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,1.0\ncpu,2,2.0\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 0
    capsys.readouterr()

    assert main(["stats", str(target), "--total"]) == 0
    rows = capsys.readouterr().out.splitlines()
    assert rows[0].endswith(",file_bytes")
    total = rows[-1].split(",")
    assert total[0] == "total"
    assert int(total[-1]) == target.stat().st_size


def test_a_value_that_is_not_a_number_is_refused_with_its_line(tmp_path, capsys):
    """A spreadsheet writes `nan` for an empty formula cell, and float() reads it happily: the sample then poisons
    every mean, min and max a query computes over the series, long after the import looked clean."""
    incoming = tmp_path / "metrics.csv"
    incoming.write_text("series,timestamp,value\ncpu,1,42.0\ncpu,2,nan\n", encoding="utf-8")
    target = tmp_path / "metrics.sqlite"
    assert main(["import", str(incoming), str(target)]) == 2
    err = capsys.readouterr().err
    assert "line 3" in err
    assert "not a finite number" in err
    assert not target.exists()


def test_stats_on_a_snapshot_it_cannot_read_prints_no_table(tmp_path, capsys):
    """The header went out before the snapshot was opened, so a caller that redirected stdout got a valid-looking empty
    table next to the error."""
    broken = tmp_path / "broken.sqlite"
    broken.write_text("not a database", encoding="utf-8")
    assert main(["stats", str(broken)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "not a database" in captured.err
