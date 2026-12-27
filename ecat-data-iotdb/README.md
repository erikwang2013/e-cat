# ecat-data-iotdb

Apache IoTDB time-series database client for e-cat (REST v2 API).

Writes use the REST v2 `insertTablet` endpoint: one tablet per `DataPoint`
with `device`, `timestamps`, `measurements`, `data_types` and a 2-D `values`
array. Each point must carry a timestamp, and tags are not representable in
`insertTablet`; writes with a missing timestamp or non-empty tags fail with
`InvalidArgument` instead of silently fabricating epoch 0 or dropping tags.

Part of the [e-cat](https://github.com/erikwang2013/e-cat) ecosystem.
