#!/bin/sh
# One-time setup of Garage for Flink, through its admin API: give the single node a role
# in the cluster layout, create the `flink` bucket, import Flink's key and allow it on the
# bucket. Each step checks first, so the Job can run again.
set -eu
A=http://garage:3903
api() { curl -sSf -H "Authorization: Bearer $GARAGE_ADMIN_TOKEN" "$@"; }
hexid() { grep -o '"id": *"[0-9a-f]\{64\}"' | head -1 | grep -o '[0-9a-f]\{64\}'; }
retry() { n=0; until "$@"; do n=$((n + 1)); [ "$n" -ge 60 ] && return 1; sleep 2; done; }

retry api -o /tmp/status "$A/v2/GetClusterStatus"
if grep -q '"layoutVersion": *0,' /tmp/status; then
  node=$(hexid </tmp/status)
  api -X POST "$A/v2/UpdateClusterLayout" \
    -d "{\"roles\":[{\"id\":\"$node\",\"zone\":\"lab\",\"capacity\":1000000000,\"tags\":[]}]}" >/dev/null
  api -X POST "$A/v2/ApplyClusterLayout" -d '{"version":1}' >/dev/null
  echo "layout applied for node $node"
fi

bucket() {
  api "$A/v2/GetBucketInfo?globalAlias=flink" 2>/dev/null ||
    api -X POST "$A/v2/CreateBucket" -d '{"globalAlias":"flink"}'
}
bucket_id=$(retry bucket | hexid)

if ! api "$A/v2/GetKeyInfo?id=$FLINK_ACCESS_KEY_ID" >/dev/null 2>&1; then
  api -X POST "$A/v2/ImportKey" \
    -d "{\"accessKeyId\":\"$FLINK_ACCESS_KEY_ID\",\"secretAccessKey\":\"$FLINK_SECRET_ACCESS_KEY\",\"name\":\"flink\"}" >/dev/null
fi
api -X POST "$A/v2/AllowBucketKey" \
  -d "{\"bucketId\":\"$bucket_id\",\"accessKeyId\":\"$FLINK_ACCESS_KEY_ID\",\"permissions\":{\"read\":true,\"write\":true,\"owner\":false}}" >/dev/null
echo "bucket flink ($bucket_id) ready for key $FLINK_ACCESS_KEY_ID"
