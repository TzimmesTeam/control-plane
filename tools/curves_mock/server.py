import argparse
import math
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from bisect import bisect_right
import json
import os
from pathlib import Path


def curve_rows(config):
    points = config["zcyc_percent"]
    grid = config["tenors"]
    xs = [x for x, _ in points]
    if len(xs) < 2 or len(grid) != 19 or config["currency"] != "RUB":
        raise ValueError("expected RUB quotes and 19 target buckets")
    for axis in (xs, grid):
        if sorted(set(axis)) != axis or not all(math.isfinite(x) and x > 0 for x in axis):
            raise ValueError("invalid tenor axis")
    stress = config["stress_pp"]
    for bucket, t in enumerate(grid, 1):
        right = min(max(bisect_right(xs, t), 1), len(xs) - 1)
        x, y = points[right - 1]
        x2, y2 = points[right]
        rate = y + (y2 - y) * (t - x) / (x2 - x)
        weight = math.exp(-t / 4)
        short = stress["short"] * weight
        long = stress["long"] * (1 - weight)
        shocks = dict(base=0, parallel_up=stress["parallel"], parallel_down=-stress["parallel"],
                      steepener=-.65 * short + .9 * long, flattener=.8 * short - .6 * long,
                      short_up=short, short_down=-short)
        for scenario, shock in shocks.items():
            factor = 100 * math.exp(-(rate + shock) * t / 100)
            if not math.isfinite(factor) or factor <= 0:
                raise ValueError("invalid discount factor")
            yield dict(bucket_id=bucket, tenor_years=t, scenario_code=scenario, df=factor)


def build_parquet(config):
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([
        pa.field("bucket_id", pa.int32(), nullable=False),
        pa.field("tenor_years", pa.float32(), nullable=False),
        pa.field("scenario_code", pa.string(), nullable=False),
        pa.field("df", pa.float64(), nullable=False),
    ])
    rows = list(curve_rows(config))
    output = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
    return output.getvalue().to_pybytes()


def serve(host, port, path):
    config = json.loads(Path(os.environ["CURVE_FILE"]).read_text())
    as_of = date.fromisoformat(config["report_date"]).isoformat()
    parquet = build_parquet(config)

    class CurvesHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            request = urlsplit(self.path)
            if request.path != path:
                self.send_error(404)
                return
            query = parse_qs(request.query, keep_blank_values=True)
            if query.get("format", ["parquet"]) != ["parquet"]:
                self.send_error(400, "format must be parquet")
                return
            dates = query.get("snapshot_date", [])
            if dates:
                try:
                    if len(dates) != 1 or date.fromisoformat(dates[0]).isoformat() != dates[0]:
                        raise ValueError
                except ValueError:
                    self.send_error(400, "snapshot_date must be YYYY-MM-DD")
                    return

                if dates[0] != as_of:
                    self.send_error(404, "market snapshot unavailable")
                    return
            self.send_response(200)
            self.send_header("X-Report-Date", as_of)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(parquet)))
            self.end_headers()
            self.wfile.write(parquet)

    with ThreadingHTTPServer((host, port), CurvesHandler) as server:
        print(f"Market curves listening on http://{host}:{server.server_port}{path}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Serve dated RUB Parquet curves")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--path", default="/api/v1/curves")
    options = parser.parse_args()
    serve(options.host, options.port, options.path)
