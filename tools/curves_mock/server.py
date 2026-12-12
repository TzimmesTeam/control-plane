import argparse
import math
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

# BCBS 368 time-bucket midpoints in years.
TENORS = (
    0.0028, 0.0417, 0.1667, 0.375, 0.625, 0.875, 1.25, 1.75, 2.5, 3.5,
    4.5, 5.5, 6.5, 7.5, 8.5, 9.5, 12.5, 17.5, 25.0,
)
SCENARIO_RATES = {
    "base": 0.05,
    "parallel_up": 0.07,
    "parallel_down": 0.03,
    "steepener": 0.055,
    "flattener": 0.045,
    "short_up": 0.06,
    "short_down": 0.04,
}


def build_parquet():
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([
        pa.field("bucket_id", pa.int32(), nullable=False),
        pa.field("tenor_years", pa.float32(), nullable=False),
        pa.field("scenario_code", pa.string(), nullable=False),
        pa.field("df", pa.float64(), nullable=False),
    ])
    rows = [
        {
            "bucket_id": bucket_id,
            "tenor_years": tenor,
            "scenario_code": scenario,
            "df": 100 * math.exp(-rate * tenor),
        }
        for bucket_id, tenor in enumerate(TENORS, start=1)
        for scenario, rate in SCENARIO_RATES.items()
    ]
    output = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
    return output.getvalue().to_pybytes()


def serve(host, port, path):
    parquet = build_parquet()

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

            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(parquet)))
            self.end_headers()
            self.wfile.write(parquet)

    with ThreadingHTTPServer((host, port), CurvesHandler) as server:
        print(f"Curves mock listening on http://{host}:{server.server_port}{path}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Serve synthetic Parquet curves for local testing")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--path", default="/api/v1/curves")
    options = parser.parse_args()
    serve(options.host, options.port, options.path)
