from __future__ import annotations

from pathlib import Path

from duckdb import DuckDBPyConnection


def write_occupancy_histogram(
    con: DuckDBPyConnection,
    occupancy_path: Path,
    histogram_path: Path,
    h3_resolution: int,
) -> None:
    from matplotlib.figure import Figure
    from matplotlib.ticker import FuncFormatter, PercentFormatter

    # DuckDB histogram boundaries are inclusive. These cover every positive BIGINT.
    full_bounds = [2**exponent - 1 for exponent in range(1, 64)]
    detail_bounds = list(range(1, 21))
    result = con.execute(
        """
        SELECT count(*),
               histogram(occupancy, ?::BIGINT[]),
               histogram(occupancy, ?::BIGINT[])
        FROM read_parquet(?)
        """,
        [full_bounds, detail_bounds, occupancy_path.as_posix()],
    ).fetchone()
    assert result is not None
    total, full_counts, detail_counts = result

    figure = Figure(figsize=(11, 8.1))
    figure.set_layout_engine("constrained", w_pad=0.15, h_pad=0.12)
    figure.suptitle("How many cells does a species occupy?", fontsize=23, weight="bold")
    figure.supxlabel(
        f"{total:,} species · Occupancy is the number of distinct H3 "
        f"resolution {h3_resolution} cells with records.\n"
        f"Source: {occupancy_path.name}",
        fontsize=10,
    )
    if total == 0:
        empty = figure.add_subplot()
        empty.set_axis_off()
        empty.text(0.5, 0.5, "No species in this dataset", ha="center", va="center")
        figure.savefig(histogram_path, dpi=165)
        return

    full = figure.add_subplot(2, 1, 1)
    detail = figure.add_subplot(2, 1, 2)
    color = "#147e85"
    for axis in (full, detail):
        axis.spines[["top", "right"]].set_visible(False)
        axis.set_axisbelow(True)
        axis.grid(axis="y", color="#dce6eb")

    last_bound = max(bound for bound in full_bounds if full_counts[bound])
    edges = [1] + [bound + 1 for bound in full_bounds if bound <= last_bound]
    counts = [full_counts[edge - 1] for edge in edges[1:]]
    bar_floor = 0.5
    full.bar(
        edges[:-1],
        [max(0.0, count - bar_floor) for count in counts],
        width=[right - left for left, right in zip(edges, edges[1:])],
        bottom=bar_floor,
        align="edge",
        color=color,
        edgecolor="white",
    )
    full.set_title("Full distribution", loc="left", weight="bold")
    full.set_xscale("log", base=2)
    full.set_yscale("log")
    full.set_xlim(edges[0], edges[-1])
    full.set_ylim(bottom=bar_floor)
    full.set_xticks(edges[::2] if len(edges) > 2 else edges)
    full.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}"))
    full.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}"))
    full.tick_params(axis="both", which="minor", length=0)
    full.set_xlabel("Occupied cells (bins double in width)")
    full.set_ylabel("Species per bin (log scale)")

    shares = [detail_counts[occupancy] / total for occupancy in detail_bounds]
    detail.bar(detail_bounds, shares, width=0.76, color=color)
    for occupancy in (1, 2, 3, 5, 10):
        share = shares[occupancy - 1]
        if share:
            detail.annotate(
                f"{share:.1%}", (occupancy, share), (0, 5),
                textcoords="offset points", ha="center", fontsize=9,
            )
    detail.set_title("Low occupancies, one bar per cell count", loc="left", weight="bold")
    detail.set_xticks(detail_bounds)
    detail.set_ylim(0, max(0.01, max(shares) * 1.15))
    detail.yaxis.set_major_formatter(PercentFormatter(1))
    detail.set_xlabel("Occupied cells")
    detail.set_ylabel("Share of all species")
    figure.savefig(histogram_path, dpi=165)
