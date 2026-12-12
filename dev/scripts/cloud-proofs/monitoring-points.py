"""monitoring-points.py METRIC SERVICE START END [ALIGNER] [PERIOD_S] [BUCKET_FILTER]

Prints Cloud Monitoring points of one metric, for the Cloud Run proof. Run with `python3 -I`.
METRIC is a full type such as run.googleapis.com/container/memory/utilizations. SERVICE is the Cloud Run
service name. When a seventh argument is given, the second argument is a bucket name instead and the
seventh argument is an extra filter, for storage.googleapis.com/api/request_count. Times are RFC3339 UTC.
The access token comes from the operator's application-default login and is never printed."""
import json
import subprocess
import sys
import urllib.parse
import urllib.request

metric, service, start, end = sys.argv[1:5]
aligner = sys.argv[5] if len(sys.argv) > 5 else "ALIGN_PERCENTILE_99"
period = sys.argv[6] if len(sys.argv) > 6 else "60"
project = "example-project"
token = subprocess.check_output(
    ["gcloud", "auth", "application-default", "print-access-token"], text=True
).strip()
flt = 'metric.type="%s" AND resource.labels.service_name="%s"' % (metric, service)
if len(sys.argv) > 7:
    flt = 'metric.type="%s" AND resource.labels.bucket_name="%s"' % (metric, service)
    flt += " AND " + sys.argv[7]
params = {
    "filter": flt,
    "interval.startTime": start,
    "interval.endTime": end,
    "aggregation.alignmentPeriod": period + "s",
    "aggregation.perSeriesAligner": aligner,
}
url = "https://monitoring.googleapis.com/v3/projects/%s/timeSeries?%s" % (
    project,
    urllib.parse.urlencode(params),
)
req = urllib.request.Request(url, headers={"Authorization": "Bearer " + token, "x-goog-user-project": project})
try:
    body = json.load(urllib.request.urlopen(req))
except urllib.error.HTTPError as err:
    print("HTTP", err.code, err.read().decode()[:400])
    sys.exit(1)
for series in body.get("timeSeries", []):
    labels = {**series.get("metric", {}).get("labels", {}), **series.get("resource", {}).get("labels", {})}
    keep = {k: v for k, v in labels.items() if k in ("method", "response_code", "instance_id", "revision_name", "state")}
    pts = series.get("points", [])
    vals = []
    for p in reversed(pts):
        v = p["value"]
        num = v.get("doubleValue", v.get("int64Value", v.get("distributionValue", {}).get("mean")))
        vals.append((p["interval"]["endTime"][11:19], num))
    print(json.dumps(keep), vals)
